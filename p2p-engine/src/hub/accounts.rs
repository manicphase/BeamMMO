use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const MAGIC: &str = "beammo-hub-accounts 1";
const TOKEN_BYTES: usize = 24;

#[derive(Clone, Debug)]
pub struct Account {
    pub name: String,
    /// Bearer token. The file is written with mode 0600.
    pub token: String,
    pub created_ms: u64,
}

#[derive(Clone, Debug, Default)]
pub struct AccountStore {
    pub accounts: BTreeMap<String, Account>,
    pub require_accounts: bool,
    pub closed_registration: bool,
}

impl AccountStore {
    pub fn load(path: &Path, require_accounts: bool, closed_registration: bool) -> Self {
        let mut store = Self {
            require_accounts,
            closed_registration,
            ..Self::default()
        };
        let Ok(text) = fs::read_to_string(path) else {
            return store;
        };
        let mut lines = text.lines();
        if lines.next().map(str::trim) != Some(MAGIC) {
            return store;
        }
        for line in lines {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split_whitespace().collect();
            match fields.as_slice() {
                ["require_accounts", value] => store.require_accounts = *value == "1",
                ["closed_registration", value] => store.closed_registration = *value == "1",
                ["account", name, token, created] => {
                    if let (Ok(created_ms), true) = (created.parse::<u64>(), valid_name(name)) {
                        store.accounts.insert(
                            (*name).to_string(),
                            Account {
                                name: (*name).to_string(),
                                token: (*token).to_string(),
                                created_ms,
                            },
                        );
                    }
                }
                _ => {}
            }
        }
        store
    }

    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut out = String::new();
        out.push_str(MAGIC);
        out.push('\n');
        out.push_str(&format!(
            "require_accounts {}\n",
            u8::from(self.require_accounts)
        ));
        out.push_str(&format!(
            "closed_registration {}\n",
            u8::from(self.closed_registration)
        ));
        for account in self.accounts.values() {
            out.push_str(&format!(
                "account {} {} {}\n",
                account.name, account.token, account.created_ms
            ));
        }
        let tmp = path.with_extension("tmp");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(out.as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn register(&mut self, name: &str) -> Result<Account, String> {
        let name = name.trim();
        if !valid_name(name) {
            return Err("name must be 1-32 characters: letters, digits, _ or -".into());
        }
        if self.accounts.contains_key(name) {
            return Err("that account already exists".into());
        }
        let token = random_token()?;
        let account = Account {
            name: name.to_string(),
            token,
            created_ms: now_ms(),
        };
        self.accounts.insert(name.to_string(), account.clone());
        Ok(account)
    }

    pub fn revoke(&mut self, name: &str) -> bool {
        self.accounts.remove(name.trim()).is_some()
    }

    pub fn token_owner(&self, token: &str) -> Option<&Account> {
        self.accounts
            .values()
            .find(|account| account.token == token)
    }

    pub fn tokens(&self) -> Vec<String> {
        self.accounts
            .values()
            .map(|account| account.token.clone())
            .collect()
    }

    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Read 24 random bytes from the OS and hex-encode them. This is a bearer
/// credential; `/dev/urandom` is the strongest source we need on Linux.
pub fn random_token() -> Result<String, String> {
    let mut bytes = [0u8; TOKEN_BYTES];
    let mut file =
        File::open("/dev/urandom").map_err(|e| format!("cannot read /dev/urandom: {e}"))?;
    file.read_exact(&mut bytes)
        .map_err(|e| format!("cannot read /dev/urandom: {e}"))?;
    let mut out = String::with_capacity(TOKEN_BYTES * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    Ok(out)
}

pub fn admin_token_file(state_dir: &Path) -> PathBuf {
    state_dir.join("admin.token")
}

/// Load an existing admin token or create one with mode 0600.
pub fn ensure_admin_token(state_dir: &Path, configured: Option<String>) -> Result<String, String> {
    if let Some(token) = configured.filter(|token| !token.trim().is_empty()) {
        return Ok(token);
    }
    let path = admin_token_file(state_dir);
    if let Ok(token) = fs::read_to_string(&path) {
        let token = token.trim().to_string();
        if !token.is_empty() {
            return Ok(token);
        }
    }
    let token = random_token()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&path)
        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| e.to_string())?;
    }
    file.write_all(token.as_bytes())
        .map_err(|e| e.to_string())?;
    file.write_all(b"\n").map_err(|e| e.to_string())?;
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "beammo-hub-accounts-{}-{}",
            std::process::id(),
            name
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join("accounts")
    }

    #[test]
    fn register_revoke_and_persist() {
        let path = temp_path("roundtrip");
        let mut store = AccountStore::default();
        let account = store.register("alice").unwrap();
        assert_eq!(account.token.len(), TOKEN_BYTES * 2);
        assert_eq!(store.token_owner(&account.token).unwrap().name, "alice");
        store.require_accounts = true;
        store.save(&path).unwrap();
        let loaded = AccountStore::load(&path, false, false);
        assert!(loaded.require_accounts);
        assert_eq!(loaded.account_count(), 1);
        assert_eq!(loaded.token_owner(&account.token).unwrap().name, "alice");
        let mut loaded = loaded;
        assert!(loaded.revoke("alice"));
        assert_eq!(loaded.account_count(), 0);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn names_are_sanitised() {
        let mut store = AccountStore::default();
        assert!(store.register("").is_err());
        assert!(store.register("space name").is_err());
        assert!(store.register("../etc").is_err());
        assert!(store.register("ok_name-1").is_ok());
    }

    #[test]
    fn admin_token_is_stable() {
        let dir =
            std::env::temp_dir().join(format!("beammo-hub-admin-{}-{}", std::process::id(), "x"));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let a = ensure_admin_token(&dir, None).unwrap();
        let b = ensure_admin_token(&dir, None).unwrap();
        assert_eq!(a, b);
        let _ = fs::remove_dir_all(&dir);
    }
}
