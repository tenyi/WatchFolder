//! 目錄監控程式：監聽指定資料夾的檔案變動，比對 SHA256 雜湊值後透過 SMTP 發送電子郵件通知。
//!
//! 使用方式：
//! 1. 複製 `.env.example` 為 `.env` 並填入 SMTP 設定
//! 2. `cargo run -- <監控目錄> <通知電子郵件>`

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::Local;
use lettre::message::{header::ContentType, Mailbox};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Message, SmtpTransport, Transport};
use notify::{EventKind, RecursiveMode};
use notify_debouncer_full::{new_debouncer, DebounceEventResult, DebouncedEvent};
use sha2::{Digest, Sha256};

/// 雜湊紀錄檔名稱，與監控目錄放在同一層
const HASHES_FILENAME: &str = "hashes.txt";

/// 預設 debounce 等待時間（毫秒），避免檔案寫入中途觸發雜湊計算
const DEFAULT_DEBOUNCE_MS: u64 = 500;

/// 定期掃描間隔，補上作業系統或 debouncer 未送達的事件
const RESCAN_INTERVAL: Duration = Duration::from_secs(60);

fn main() {
    if let Err(e) = run() {
        eprintln!("錯誤: {e:#}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    // 載入專案根目錄的 .env（檔案不存在時不視為錯誤）
    dotenvy::dotenv().ok();

    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        bail!("使用方式: {} <監控目錄> <通知電子郵件>", args[0]);
    }

    let watch_dir = PathBuf::from(&args[1]);
    let notify_email = args[2].clone();

    if !watch_dir.is_dir() {
        bail!("監控目錄不存在或不是資料夾: {}", watch_dir.display());
    }
    let watch_dir = watch_dir
        .canonicalize()
        .with_context(|| format!("無法解析監控目錄: {}", watch_dir.display()))?;

    let smtp = SmtpConfig::from_env()?;
    let debounce_ms = env::var("DEBOUNCE_MS")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()
        .context("DEBOUNCE_MS 必須為正整數")?
        .unwrap_or(DEFAULT_DEBOUNCE_MS);

    let hashes_path = watch_dir.join(HASHES_FILENAME);
    let mut file_hashes = load_hashes(&watch_dir, &hashes_path)?;
    write_hashes(&file_hashes, &hashes_path)?;

    // 單一背景 worker 依序寄信，避免大量 thread::spawn
    let email_tx = spawn_email_worker(smtp);

    let (debounce_tx, debounce_rx) = mpsc::channel::<DebounceEventResult>();
    let mut debouncer = new_debouncer(Duration::from_millis(debounce_ms), None, move |result| {
        if debounce_tx.send(result).is_err() {
            eprintln!("debouncer channel 已關閉");
        }
    })
    .context("無法建立檔案監聽 debouncer")?;

    debouncer
        .watch(&watch_dir, RecursiveMode::Recursive)
        .with_context(|| format!("無法監聽目錄: {}", watch_dir.display()))?;

    println!(
        "開始監控 {}，通知信箱: {}",
        watch_dir.display(),
        notify_email
    );

    // 開始監聽後才比對，補上程式停止期間的變動，且不留監聽空窗
    reconcile(
        &watch_dir,
        &hashes_path,
        &mut file_hashes,
        &notify_email,
        &email_tx,
    )?;
    let mut last_scan = Instant::now();

    loop {
        let wait = RESCAN_INTERVAL.saturating_sub(last_scan.elapsed());
        let changed = match debounce_rx.recv_timeout(wait) {
            Ok(Ok(events)) => events.iter().any(|e| needs_scan(e, &hashes_path)),
            Ok(Err(errors)) => {
                for e in errors {
                    eprintln!("監視錯誤: {e:?}");
                }
                true
            }
            Err(RecvTimeoutError::Timeout) => true,
            Err(RecvTimeoutError::Disconnected) => bail!("檔案監聽已中斷"),
        };
        if !changed && last_scan.elapsed() < RESCAN_INTERVAL {
            continue;
        }

        // 單次比對失敗只記錄並繼續，不讓暫時性錯誤終止整個監控
        if let Err(e) = reconcile(
            &watch_dir,
            &hashes_path,
            &mut file_hashes,
            &notify_email,
            &email_tx,
        ) {
            eprintln!("比對目錄失敗，稍後重試: {e:#}");
        }
        last_scan = Instant::now();
    }
}

/// SMTP 連線設定，從環境變數載入
struct SmtpConfig {
    host: String,
    port: u16,
    username: String,
    password: String,
    from: String,
}

impl SmtpConfig {
    fn from_env() -> Result<Self> {
        Ok(Self {
            host: require_env("SMTP_HOST")?,
            port: env::var("SMTP_PORT")
                .unwrap_or_else(|_| "587".to_string())
                .parse()
                .context("SMTP_PORT 必須為有效埠號")?,
            username: require_env("SMTP_USERNAME")?,
            password: require_env("SMTP_PASSWORD")?,
            from: require_env("SMTP_FROM")?,
        })
    }
}

fn require_env(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("缺少必要的環境變數: {key}"))
}

/// 待寄出的郵件工作項目
struct EmailJob {
    to: String,
    body: String,
}

struct EventOutcome {
    hashes: HashMap<String, String>,
    emails: Vec<EmailJob>,
}

/// 建立單一背景執行緒處理所有寄信任務
fn spawn_email_worker(smtp: SmtpConfig) -> Sender<EmailJob> {
    let (tx, rx) = mpsc::channel::<EmailJob>();

    thread::spawn(move || {
        let mailer = match build_mailer(&smtp) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("無法建立 SMTP 連線: {e:#}");
                return;
            }
        };

        for job in rx {
            if let Err(e) = send_email(&mailer, &smtp.from, &job.to, &job.body) {
                eprintln!("無法發送電子郵件至 {}: {e:#}", job.to);
            } else {
                println!("電子郵件已成功發送至 {}", job.to);
            }
        }
    });

    tx
}

fn build_mailer(smtp: &SmtpConfig) -> Result<SmtpTransport> {
    let creds = Credentials::new(smtp.username.clone(), smtp.password.clone());
    // 465 一連線即為 TLS；其他埠先明文連線再以 STARTTLS 升級，伺服器不支援時拒絕寄送
    let builder = if smtp.port == 465 {
        SmtpTransport::relay(&smtp.host)
    } else {
        SmtpTransport::starttls_relay(&smtp.host)
    };
    Ok(builder
        .with_context(|| format!("無法連線至 SMTP 伺服器: {}", smtp.host))?
        .port(smtp.port)
        .credentials(creds)
        .build())
}

fn send_email(mailer: &SmtpTransport, from: &str, to: &str, body: &str) -> Result<()> {
    let email = Message::builder()
        .from(from.parse::<Mailbox>().context("SMTP_FROM 格式無效")?)
        .to(to.parse::<Mailbox>().context("通知電子郵件格式無效")?)
        .subject("檔案變動通知")
        .header(ContentType::TEXT_PLAIN)
        .body(body.to_string())?;

    mailer.send(&email).context("SMTP 寄信失敗")?;
    Ok(())
}

/// 事件只作為觸發掃描的訊號；略過讀取事件與程式自己的寫入，避免無限迴圈
fn needs_scan(event: &DebouncedEvent, hashes_path: &Path) -> bool {
    event.need_rescan()
        || (!matches!(event.kind, EventKind::Access(_))
            && event.paths.iter().any(|p| !is_hashes_file(p, hashes_path)))
}

/// 重新掃描目錄並與已知雜湊比對，持久化結果後排入通知郵件
fn reconcile(
    watch_dir: &Path,
    hashes_path: &Path,
    file_hashes: &mut HashMap<String, String>,
    notify_email: &str,
    email_tx: &Sender<EmailJob>,
) -> Result<()> {
    let outcome = plan_rescan(watch_dir, hashes_path, file_hashes, notify_email)?;

    if outcome.hashes == *file_hashes {
        return Ok(());
    }

    // 寫入成功後才更新記憶體基準；寄信失敗不回滾，避免重複通知同一變更。
    write_hashes(&outcome.hashes, hashes_path)?;
    *file_hashes = outcome.hashes;
    for email in outcome.emails {
        if let Err(e) = queue_email(email_tx, email) {
            eprintln!("無法排入通知郵件，雜湊狀態已更新: {e:#}");
        }
    }

    Ok(())
}

fn plan_rescan(
    watch_dir: &Path,
    hashes_path: &Path,
    file_hashes: &HashMap<String, String>,
    notify_email: &str,
) -> Result<EventOutcome> {
    let hashes = scan_directory(watch_dir, hashes_path, file_hashes)?;
    let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S");
    let mut emails = Vec::new();

    for (path, new_hash) in &hashes {
        match file_hashes.get(path) {
            Some(old_hash) if old_hash == new_hash => {}
            Some(old_hash) => {
                emails.push(EmailJob {
                    to: notify_email.to_string(),
                    body: format!(
                    "檔案變動時間: {timestamp}\n路徑: {path}\n原始雜湊值: {old_hash}\n新的雜湊值: {new_hash}"
                    ),
                });
            }
            None => {
                emails.push(EmailJob {
                    to: notify_email.to_string(),
                    body: format!(
                        "檔案變動時間: {timestamp}\n路徑: {path}\n新的雜湊值: {new_hash}"
                    ),
                });
            }
        }
    }

    for (path, old_hash) in file_hashes {
        if !hashes.contains_key(path) {
            emails.push(EmailJob {
                to: notify_email.to_string(),
                body: format!("檔案刪除時間: {timestamp}\n路徑: {path}\n刪除前雜湊值: {old_hash}"),
            });
        }
    }

    Ok(EventOutcome { hashes, emails })
}

/// 是否為根目錄的 `hashes.txt` 或其暫存檔
fn is_hashes_file(path: &Path, hashes_path: &Path) -> bool {
    path == hashes_path || path == temp_hashes_path(hashes_path)
}

fn temp_hashes_path(hashes_path: &Path) -> PathBuf {
    hashes_path.with_extension("txt.tmp")
}

/// 將路徑轉為一致的 key（優先使用 canonical 絕對路徑）
fn path_key(path: &Path) -> Result<String> {
    let resolved = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    Ok(resolved.to_string_lossy().into_owned())
}

/// 載入 `hashes.txt`；若不存在則遞迴掃描監控目錄建立基準雜湊
fn load_hashes(watch_dir: &Path, hashes_path: &Path) -> Result<HashMap<String, String>> {
    match File::open(hashes_path) {
        Ok(file) => {
            let reader = BufReader::new(file);
            let mut hashes = HashMap::new();
            for line in reader.lines() {
                let line = line.context("讀取 hashes.txt 失敗")?;
                if let Some((path, hash)) = parse_hash_line(&line) {
                    hashes.insert(path, hash);
                }
            }
            Ok(hashes)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            scan_directory(watch_dir, hashes_path, &HashMap::new())
        }
        Err(e) => Err(e).context("無法開啟 hashes.txt"),
    }
}

/// 解析雜湊紀錄行：新格式為 tab 分隔，舊格式為第一個冒號分隔（向下相容）
fn parse_hash_line(line: &str) -> Option<(String, String)> {
    if let Some((path, hash)) = line.rsplit_once('\t') {
        if !path.is_empty() && !hash.is_empty() {
            return Some((path.replace('\0', "\n"), hash.to_string()));
        }
    }
    let mut parts = line.splitn(2, ':');
    match (parts.next(), parts.next()) {
        (Some(path), Some(hash)) if !path.is_empty() && !hash.is_empty() => {
            Some((path.to_string(), hash.to_string()))
        }
        _ => None,
    }
}

/// 遞迴掃描監控目錄內所有檔案（與 watcher 的 Recursive 範圍一致）
///
/// 無法讀取的項目沿用 `known` 中的舊雜湊，避免誤報為刪除；根目錄無法讀取則回傳錯誤。
fn scan_directory(
    watch_dir: &Path,
    hashes_path: &Path,
    known: &HashMap<String, String>,
) -> Result<HashMap<String, String>> {
    let mut hashes = HashMap::new();
    let mut visited = HashSet::new();
    scan_directory_inner(watch_dir, hashes_path, known, &mut visited, &mut hashes)?;
    Ok(hashes)
}

fn scan_directory_inner(
    dir: &Path,
    hashes_path: &Path,
    known: &HashMap<String, String>,
    visited: &mut HashSet<PathBuf>,
    hashes: &mut HashMap<String, String>,
) -> Result<()> {
    let context = || format!("無法讀取目錄: {}", dir.display());
    // 避免 symlink 迴圈造成重複掃描
    if !visited.insert(dir.canonicalize().with_context(context)?) {
        return Ok(());
    }

    for entry in fs::read_dir(dir).with_context(context)? {
        let path = entry.with_context(context)?.path();
        if is_hashes_file(&path, hashes_path) {
            continue;
        }

        if let Err(e) = scan_entry(&path, hashes_path, known, visited, hashes) {
            // 掃描途中消失的檔案與失效的 symlink 視為不存在
            if is_not_found(&e) {
                continue;
            }
            eprintln!("無法掃描，沿用舊雜湊: {e:#}");
            let key = path_key(&path)?;
            for (known_path, hash) in known {
                if Path::new(known_path).starts_with(&key) {
                    hashes
                        .entry(known_path.clone())
                        .or_insert_with(|| hash.clone());
                }
            }
        }
    }
    Ok(())
}

fn scan_entry(
    path: &Path,
    hashes_path: &Path,
    known: &HashMap<String, String>,
    visited: &mut HashSet<PathBuf>,
    hashes: &mut HashMap<String, String>,
) -> Result<()> {
    let metadata =
        fs::metadata(path).with_context(|| format!("無法讀取檔案資訊: {}", path.display()))?;
    if metadata.is_dir() {
        scan_directory_inner(path, hashes_path, known, visited, hashes)?;
    } else if metadata.is_file() {
        hashes.insert(path_key(path)?, calculate_hash(path)?);
    }
    Ok(())
}

fn is_not_found(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}

/// 先寫入暫存檔再取代原檔，避免中途失敗留下殘缺的 `hashes.txt`
fn write_hashes(hashes: &HashMap<String, String>, hashes_path: &Path) -> Result<()> {
    let temp_path = temp_hashes_path(hashes_path);
    let file =
        File::create(&temp_path).with_context(|| format!("無法寫入 {}", temp_path.display()))?;
    let mut writer = BufWriter::new(file);

    for (path, hash) in hashes {
        // 以最後一個 tab 分隔；路徑不可能含 NUL，用來代替換行以維持一行一筆
        let path = path.replace('\n', "\0");
        writeln!(writer, "{path}\t{hash}").context("寫入 hashes.txt 失敗")?;
    }
    writer.flush().context("寫入 hashes.txt 失敗")?;
    writer
        .get_ref()
        .sync_all()
        .context("寫入 hashes.txt 失敗")?;
    fs::rename(&temp_path, hashes_path)
        .with_context(|| format!("無法取代 {}", hashes_path.display()))
}

fn calculate_hash(path: &Path) -> Result<String> {
    let mut file = File::open(path).with_context(|| format!("無法開啟檔案: {}", path.display()))?;
    let mut sha256 = Sha256::new();
    std::io::copy(&mut file, &mut sha256)
        .with_context(|| format!("無法讀取檔案: {}", path.display()))?;
    Ok(hex::encode(sha256.finalize()))
}

fn queue_email(email_tx: &Sender<EmailJob>, email: EmailJob) -> Result<()> {
    email_tx.send(email).context("郵件佇列已關閉")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use notify::event::{AccessKind, Flag, ModifyKind};
    use notify::Event;
    use std::sync::mpsc::Receiver;
    use tempfile::tempdir;

    fn key(path: &Path) -> String {
        path.canonicalize()
            .unwrap_or_else(|_| path.to_path_buf())
            .to_string_lossy()
            .into_owned()
    }

    fn queued_jobs(rx: &Receiver<EmailJob>) -> Vec<EmailJob> {
        rx.try_iter().collect()
    }

    #[test]
    fn parse_hash_line_supports_tab_and_legacy_formats() {
        assert_eq!(
            parse_hash_line("/tmp/a:b.txt\t012345"),
            Some(("/tmp/a:b.txt".to_string(), "012345".to_string()))
        );
        assert_eq!(
            parse_hash_line("/tmp/a:b.txt:012345"),
            Some(("/tmp/a".to_string(), "b.txt:012345".to_string()))
        );
        assert_eq!(parse_hash_line("invalid"), None);
        assert_eq!(parse_hash_line("\t012345"), None);
    }

    #[test]
    fn scan_directory_and_hashes_round_trip() {
        let temp = tempdir().unwrap();
        let nested = temp.path().join("nested");
        fs::create_dir(&nested).unwrap();
        let file = nested.join("data.txt");
        fs::write(&file, "initial").unwrap();
        let hashes_path = temp.path().join(HASHES_FILENAME);

        let hashes = scan_directory(temp.path(), &hashes_path, &HashMap::new()).unwrap();

        assert_eq!(
            hashes.get(&key(&file)),
            Some(&calculate_hash(&file).unwrap())
        );
        assert!(!hashes.contains_key(&key(&hashes_path)));

        write_hashes(&hashes, &hashes_path).unwrap();
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);
    }

    #[test]
    fn file_lifecycle_updates_hashes_and_queues_notifications() {
        let temp = tempdir().unwrap();
        let file = temp.path().join("watched.txt");
        let hashes_path = temp.path().join(HASHES_FILENAME);
        let (tx, rx) = mpsc::channel();
        let mut hashes = HashMap::new();

        fs::write(&file, "one").unwrap();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();
        assert_eq!(
            hashes.get(&key(&file)),
            Some(&calculate_hash(&file).unwrap())
        );
        assert_eq!(queued_jobs(&rx).len(), 1);
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);

        fs::write(&file, "two").unwrap();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();
        assert_eq!(queued_jobs(&rx).len(), 1);

        let unchanged = hashes.clone();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();
        assert_eq!(hashes, unchanged);
        assert!(queued_jobs(&rx).is_empty());

        fs::remove_file(&file).unwrap();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();
        assert!(!hashes.contains_key(&key(&file)));
        assert_eq!(queued_jobs(&rx).len(), 1);
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);
    }

    #[test]
    fn rename_removes_old_hash_and_persists_new_path() {
        let temp = tempdir().unwrap();
        let old_path = temp.path().join("old.txt");
        let new_path = temp.path().join("new.txt");
        let hashes_path = temp.path().join(HASHES_FILENAME);
        fs::write(&old_path, "same contents").unwrap();
        let mut hashes = scan_directory(temp.path(), &hashes_path, &HashMap::new()).unwrap();
        let (tx, rx) = mpsc::channel();

        fs::rename(&old_path, &new_path).unwrap();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();

        assert!(!hashes.contains_key(&key(&old_path)));
        assert!(hashes.contains_key(&key(&new_path)));
        assert!(hashes_path.exists());
        let persisted = fs::read_to_string(&hashes_path).unwrap();
        assert!(persisted.contains(&key(&new_path)));
        assert!(!persisted.contains(&key(&old_path)));
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);
        assert_eq!(queued_jobs(&rx).len(), 2);
    }

    #[test]
    fn nested_hashes_file_is_monitored_but_root_hashes_file_is_ignored() {
        let temp = tempdir().unwrap();
        let nested_dir = temp.path().join("nested");
        fs::create_dir(&nested_dir).unwrap();
        let nested_hashes = nested_dir.join(HASHES_FILENAME);
        let root_hashes = temp.path().join(HASHES_FILENAME);
        fs::write(&root_hashes, "root state").unwrap();
        fs::write(&nested_hashes, "initial").unwrap();

        let mut hashes = scan_directory(temp.path(), &root_hashes, &HashMap::new()).unwrap();
        assert!(hashes.contains_key(&key(&nested_hashes)));
        assert!(!hashes.contains_key(&key(&root_hashes)));

        fs::write(&nested_hashes, "changed").unwrap();
        let (tx, rx) = mpsc::channel();
        reconcile(
            temp.path(),
            &root_hashes,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();

        assert_eq!(
            hashes.get(&key(&nested_hashes)),
            Some(&calculate_hash(&nested_hashes).unwrap())
        );
        assert_eq!(queued_jobs(&rx).len(), 1);
    }

    #[test]
    fn closed_email_queue_does_not_block_hash_persistence() {
        let temp = tempdir().unwrap();
        let file = temp.path().join("watched.txt");
        let hashes_path = temp.path().join(HASHES_FILENAME);
        fs::write(&file, "new content").unwrap();
        let mut hashes = HashMap::new();
        let (tx, rx) = mpsc::channel();
        drop(rx);

        let result = reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        );

        assert!(result.is_ok());
        assert!(hashes_path.exists());
        let persisted = fs::read_to_string(&hashes_path).unwrap();
        assert!(persisted.contains(&key(&file)));
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);
        assert_eq!(
            hashes.get(&key(&file)),
            Some(&calculate_hash(&file).unwrap())
        );
    }

    #[test]
    fn removed_directory_reports_every_file() {
        let temp = tempdir().unwrap();
        let sub = temp.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("a"), "a").unwrap();
        fs::write(sub.join("b"), "b").unwrap();
        let hashes_path = temp.path().join(HASHES_FILENAME);
        let mut hashes = scan_directory(temp.path(), &hashes_path, &HashMap::new()).unwrap();
        let (tx, rx) = mpsc::channel();

        fs::remove_dir_all(&sub).unwrap();
        reconcile(
            temp.path(),
            &hashes_path,
            &mut hashes,
            "to@example.com",
            &tx,
        )
        .unwrap();

        assert!(hashes.is_empty());
        assert_eq!(queued_jobs(&rx).len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_entries_keep_known_hashes_without_blocking_others() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let locked_file = root.join("locked.txt");
        let locked_dir = root.join("locked");
        fs::create_dir(&locked_dir).unwrap();
        fs::write(&locked_file, "a").unwrap();
        fs::write(locked_dir.join("inner.txt"), "b").unwrap();
        let hashes_path = root.join(HASHES_FILENAME);
        let known = scan_directory(&root, &hashes_path, &HashMap::new()).unwrap();
        fs::write(root.join("new.txt"), "c").unwrap();

        let set_mode = |path: &Path, mode| {
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap()
        };
        // 目錄分別測試完全不可讀 (000) 與可列出但不可存取 (400)
        let mut results = Vec::new();
        for dir_mode in [0o000, 0o400] {
            set_mode(&locked_file, 0o000);
            set_mode(&locked_dir, dir_mode);
            results.push(scan_directory(&root, &hashes_path, &known));
            set_mode(&locked_file, 0o600);
            set_mode(&locked_dir, 0o700);
        }

        for result in results {
            let hashes = result.unwrap();
            assert_eq!(hashes.len(), 3);
            assert!(known
                .iter()
                .all(|(path, hash)| hashes.get(path) == Some(hash)));
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlink_loop_is_scanned_once() {
        let temp = tempdir().unwrap();
        fs::write(temp.path().join("a"), "a").unwrap();
        std::os::unix::fs::symlink(".", temp.path().join("loop1")).unwrap();
        std::os::unix::fs::symlink(".", temp.path().join("loop2")).unwrap();
        let hashes_path = temp.path().join(HASHES_FILENAME);

        let hashes = scan_directory(temp.path(), &hashes_path, &HashMap::new()).unwrap();
        assert_eq!(hashes.len(), 1);
    }

    #[test]
    fn missing_root_is_an_error_instead_of_mass_deletion() {
        let temp = tempdir().unwrap();
        let root = temp.path().join("gone");
        let known = HashMap::from([("x".to_string(), "hash".to_string())]);
        assert!(scan_directory(&root, &root.join(HASHES_FILENAME), &known).is_err());
    }

    #[test]
    fn special_characters_in_paths_round_trip() {
        let temp = tempdir().unwrap();
        let hashes_path = temp.path().join(HASHES_FILENAME);
        let hashes = HashMap::from([("/tmp/a\tb\nc:d".to_string(), "012345".to_string())]);

        write_hashes(&hashes, &hashes_path).unwrap();
        assert_eq!(load_hashes(temp.path(), &hashes_path).unwrap(), hashes);
        assert!(!temp_hashes_path(&hashes_path).exists());
    }

    #[test]
    fn only_relevant_events_trigger_scan() {
        let hashes_path = Path::new("/watch/hashes.txt");
        let temp_path = temp_hashes_path(hashes_path);
        let file = Path::new("/watch/file");
        let modify = EventKind::Modify(ModifyKind::Any);
        let check =
            |event: Event| needs_scan(&DebouncedEvent::new(event, Instant::now()), hashes_path);

        assert!(check(Event::new(modify).add_path(file.into())));
        assert!(!check(
            Event::new(modify)
                .add_path(temp_path)
                .add_path(hashes_path.into())
        ));
        assert!(!check(
            Event::new(EventKind::Access(AccessKind::Any)).add_path(file.into())
        ));
        assert!(check(Event::new(EventKind::Other).set_flag(Flag::Rescan)));
    }

    #[test]
    fn non_465_port_requires_starttls_before_login() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream.write_all(b"220 test\r\n").unwrap();
            // 只提供 AUTH、不提供 STARTTLS，客戶端不得送出帳密
            let mut received = String::new();
            for line in BufReader::new(stream.try_clone().unwrap()).lines() {
                let Ok(line) = line else { break };
                if line.starts_with("EHLO") {
                    stream.write_all(b"250-test\r\n250 AUTH PLAIN\r\n").unwrap();
                }
                received.push_str(&line);
            }
            received
        });
        let mailer = build_mailer(&SmtpConfig {
            host: "127.0.0.1".to_string(),
            port,
            username: "user".to_string(),
            password: "secret".to_string(),
            from: "from@example.com".to_string(),
        })
        .unwrap();

        assert!(send_email(&mailer, "from@example.com", "to@example.com", "內容").is_err());
        let received = server.join().unwrap();
        assert!(received.starts_with("EHLO"), "{received}");
        assert!(!received.contains("AUTH"), "{received}");
    }
}
