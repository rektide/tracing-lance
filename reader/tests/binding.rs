use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
};
use tracing_lance::initialize;
use tracing_lance_reader::{Mode, ReadError, Reader, Start, Step, Token};
use uuid::Uuid;

#[test]
fn canonical_binding_safe_errors_and_no_implicit_creation() {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/reader");
    fs::create_dir_all(&scratch).unwrap();
    let scratch = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch.canonicalize().unwrap())
        .unwrap();
    let root = scratch.path().join("synthetic");
    let id = Uuid::from_u128(42);
    let other = Uuid::from_u128(43);
    let open = || Reader::open(&root, id, Start::Beginning, Mode::Follow);
    assert_eq!(open().err(), Some(ReadError::SourceMissing));
    assert!(!root.exists());
    initialize(&root, id).unwrap();
    assert_eq!(Reader::open(&root, other, Start::Beginning, Mode::Once).err(), Some(ReadError::WrongGeneration));
    assert_eq!(
        Reader::open(&root, id, Start::After(Token::new(other, 0).unwrap()), Mode::Once).err(),
        Some(ReadError::WrongGeneration)
    );
    assert_eq!(
        Reader::open(&root, id, Start::After(Token::new(id, u64::MAX).unwrap()), Mode::Once).err(),
        Some(ReadError::AheadOfTip)
    );
    assert_eq!(
        Reader::open(&root.join("."), id, Start::Beginning, Mode::Once).err(),
        Some(ReadError::InvalidRoot)
    );
    let alias = scratch.path().join("alias");
    symlink(&root, &alias).unwrap();
    assert_eq!(Reader::open(&alias, id, Start::Beginning, Mode::Once).err(), Some(ReadError::InvalidRoot));
    let mut following = open().unwrap();
    assert!(matches!(following.poll(), Ok(Step::AtTip(0))));
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();
    tokio.block_on(async {
        assert_eq!(open().err(), Some(ReadError::InvalidRuntime));
        assert_eq!(following.poll().err(), Some(ReadError::InvalidRuntime));
    });
    let table = root.join("events.lance");
    let away = root.join("hidden-table");
    fs::rename(&table, &away).unwrap();
    assert_eq!(open().err(), Some(ReadError::SourceMissing));
    assert!(!table.exists());
    fs::rename(&away, &table).unwrap();

    let head = root.join("head");
    let original = fs::read(&head).unwrap();
    fs::write(&head, vec![b'x'; 16385]).unwrap();
    assert_eq!(open().err(), Some(ReadError::InconsistentHistory));
    fs::write(&head, b"private malformed register").unwrap();
    assert_eq!(open().err(), Some(ReadError::InconsistentHistory));
    fs::write(head, original).unwrap();
    let gate = root.join("read-gate");
    fs::rename(&gate, root.join("prior-gate")).unwrap();
    fs::File::create_new(&gate).unwrap();
    assert_eq!(open().err(), Some(ReadError::RootBinding));
    assert_eq!(following.poll().err(), Some(ReadError::RootBinding));
    fs::rename(root.join("prior-gate"), &gate).unwrap();
    let mut following = open().unwrap();
    let moved = scratch.path().join("moved");
    fs::rename(&root, &moved).unwrap();
    assert_eq!(Reader::open(&moved, id, Start::Beginning, Mode::Once).err(), Some(ReadError::RootBinding));
    initialize(&root, other).unwrap();
    assert_eq!(following.poll().err(), Some(ReadError::WrongGeneration));
    fs::rename(&root, scratch.path().join("other")).unwrap();
    initialize(&root, id).unwrap();
    let mut now_following = open().unwrap();
    fs::rename(&root, scratch.path().join("third")).unwrap();
    initialize(&root, id).unwrap();
    assert_eq!(now_following.poll().err(), Some(ReadError::RootBinding));
}
