//! Lets the embedder of a WASI build do the store encryption and PBKDF2, which
//! are slow in a wasm interpreter. Without an embedder that offers this, the
//! SDK does them itself.
use std::sync::OnceLock;

use zeroize::Zeroizing;

type Run = fn(u32, &[u8]) -> Option<Vec<u8>>;
static RUN: OnceLock<Run> = OnceLock::new();

pub fn set_host(run: Run) {
    let _ = RUN.set(run);
}

fn input(password: &[u8], salt: &[u8], rounds: u32, length: usize) -> Zeroizing<Vec<u8>> {
    let mut buf = Zeroizing::new(Vec::with_capacity(12 + salt.len() + password.len()));
    buf.extend(rounds.to_le_bytes());
    buf.extend((length as u32).to_le_bytes());
    buf.extend((salt.len() as u32).to_le_bytes());
    buf.extend(salt);
    buf.extend(password);
    buf
}

/// Starts `derive(11, ..)` for 32 bytes on another thread of the embedder. True
/// once `derive` with the same input has the answer at once, or if there is
/// nobody to ask.
pub fn is_derived(password: &[u8], salt: &[u8], rounds: u32) -> bool {
    let Some(run) = RUN.get() else { return true };
    run(18, &input(password, salt, rounds, 32)).is_none_or(|r| r == [1])
}

pub fn derive(op: u32, password: &[u8], salt: &[u8], rounds: u32, out: &mut [u8]) -> bool {
    let Some(run) = RUN.get() else { return false };
    let buf = input(password, salt, rounds, out.len());
    let Some(key) = run(op, &buf) else { return false };
    let key = Zeroizing::new(key);
    if key.len() != out.len() {
        return false;
    }
    out.copy_from_slice(&key);
    true
}

// Optional accelerators only. Bound the temporary buffer on both sides.
// Allocate once, so a reallocation doesn't leave an older key copy behind.
fn store(op: u32, parts: &[&[u8]]) -> Option<Vec<u8>> {
    let run = RUN.get()?;
    let n = parts.iter().try_fold(0usize, |sum, p| sum.checked_add(p.len()))?;
    if n > 8 * 1024 * 1024 {
        return None;
    }
    let mut buf = Zeroizing::new(Vec::with_capacity(n));
    for p in parts {
        buf.extend_from_slice(p);
    }
    run(op, &buf)
}

pub fn hash_key(seed: &[u8; 32], table: &str, key: &[u8]) -> Option<[u8; 32]> {
    if table.len() > 128 {
        return None;
    }
    store(13, &[seed, &[table.len() as u8], table.as_bytes(), key])?.try_into().ok()
}

pub fn seal(key: &[u8; 32], nonce: &[u8; 24], data: &[u8]) -> Option<Vec<u8>> {
    let ciphertext = store(14, &[key, nonce, data])?;
    (ciphertext.len() == data.len() + 16).then_some(ciphertext)
}

pub fn open(key: &[u8; 32], nonce: &[u8; 24], data: &[u8]) -> Option<Result<Vec<u8>, ()>> {
    use zeroize::Zeroize;
    let mut plaintext = store(15, &[key, nonce, data])?;
    if plaintext.pop() == Some(1) && plaintext.len() + 16 == data.len() {
        Some(Ok(plaintext))
    } else {
        plaintext.zeroize();
        Some(Err(()))
    }
}
