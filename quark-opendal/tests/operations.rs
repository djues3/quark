use std::time::Duration;

use opendal_core::{BytesRange, ErrorKind, Operator};
use quark_opendal::QuarkBuilder;
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker_with_heartbeat, test_coordinator_config,
};
use tempfile::TempDir;

async fn setup_operator(block_size: usize) -> (TempDir, Operator) {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();

    let operator = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/workspace")
            .block_size(block_size),
    )
    .unwrap();

    (temp_dir, operator)
}

async fn wait_for_file_size(operator: &Operator, path: &str, expected: u64) {
    for _ in 0..100 {
        if let Ok(meta) = operator.stat(path).await
            && meta.content_length() == expected
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {path} to report size {expected}");
}

#[tokio::test]
async fn create_dir_and_stat_semantics() {
    let (_tmp, op) = setup_operator(16).await;

    // Nested creation creates all missing parents.
    op.create_dir("a/b/c/").await.unwrap();
    assert!(op.stat("a/").await.unwrap().is_dir());
    assert!(op.stat("a/b/").await.unwrap().is_dir());
    assert!(op.stat("a/b/c/").await.unwrap().is_dir());

    // Idempotent when directory already exists.
    op.create_dir("a/b/c/").await.unwrap();

    // Creating a directory at an existing file path fails.
    op.write("a/file.txt", "hello").await.unwrap();
    let err = op.create_dir("a/file.txt/").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotADirectory);
}

#[tokio::test]
async fn write_streaming_empty_overwrite_if_not_exists_and_abort() {
    let (_tmp, op) = setup_operator(8).await;

    // Single-shot write auto-creates parent directories.
    let meta = op
        .write("nested/dir/hello.txt", "hello world")
        .await
        .unwrap();
    assert!(meta.is_file());
    assert_eq!(meta.content_length(), 11);
    assert_eq!(
        op.read("nested/dir/hello.txt").await.unwrap().to_vec(),
        b"hello world"
    );

    // Multi-chunk streaming across multiple 8-byte blocks (small, exact, and >2-block chunks).
    let mut writer = op.writer("streamed.bin").await.unwrap();
    writer.write("abc").await.unwrap(); // 3 bytes (buffered)
    writer.write("defgh").await.unwrap(); // 8 bytes -> flush block 0
    writer.write("0123456789ABCDEFxy").await.unwrap(); // 18 bytes -> flush blocks 1 & 2, 2 buffered
    writer.write("z!").await.unwrap(); // 4 buffered -> flushed on close
    let streamed_meta = writer.close().await.unwrap();
    let expected = b"abcdefgh0123456789ABCDEFxyz!";
    assert_eq!(streamed_meta.content_length(), expected.len() as u64);
    assert_eq!(op.read("streamed.bin").await.unwrap().to_vec(), expected);

    // Wait for worker block-size report and verify range + suffix reads on OpenDAL-written file.
    wait_for_file_size(&op, "streamed.bin", expected.len() as u64).await;
    let reader = op.reader("streamed.bin").await.unwrap();
    assert_eq!(reader.read(4..18).await.unwrap().to_vec(), &expected[4..18]);
    assert_eq!(
        reader.read(BytesRange::suffix(5)).await.unwrap().to_vec(),
        &expected[expected.len() - 5..]
    );

    // Empty file write + read + stat.
    let empty_meta = op.write("empty.txt", Vec::<u8>::new()).await.unwrap();
    assert_eq!(empty_meta.content_length(), 0);
    assert!(op.read("empty.txt").await.unwrap().is_empty());
    assert_eq!(op.stat("empty.txt").await.unwrap().content_length(), 0);

    // if_not_exists fails on existing file with ConditionNotMatch and preserves original data.
    let err = op
        .write_with("nested/dir/hello.txt", "should fail")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(
        op.read("nested/dir/hello.txt").await.unwrap().to_vec(),
        b"hello world"
    );

    // if_not_exists succeeds on a new file.
    op.write_with("nested/dir/fresh.txt", "fresh")
        .if_not_exists(true)
        .await
        .unwrap();
    assert_eq!(
        op.read("nested/dir/fresh.txt").await.unwrap().to_vec(),
        b"fresh"
    );

    // Aborting a new write leaves no file behind.
    let mut aborted_new = op.writer("aborted.txt").await.unwrap();
    aborted_new
        .write("partial data over one block")
        .await
        .unwrap();
    aborted_new.abort().await.unwrap();
    assert_eq!(
        op.stat("aborted.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // Aborting an overwrite leaves the original file untouched.
    let mut aborted_overwrite = op.writer("nested/dir/hello.txt").await.unwrap();
    aborted_overwrite
        .write("replacement that will be aborted")
        .await
        .unwrap();
    aborted_overwrite.abort().await.unwrap();
    assert_eq!(
        op.read("nested/dir/hello.txt").await.unwrap().to_vec(),
        b"hello world"
    );

    // Completing an overwrite replaces the file contents cleanly.
    op.write("nested/dir/hello.txt", "updated contents!")
        .await
        .unwrap();
    assert_eq!(
        op.read("nested/dir/hello.txt").await.unwrap().to_vec(),
        b"updated contents!"
    );
}

#[tokio::test]
async fn delete_single_empty_dir_and_recursive() {
    let (_tmp, op) = setup_operator(16).await;

    op.write("tree/sub/a.txt", "alpha").await.unwrap();
    op.write("tree/sub/b.txt", "beta").await.unwrap();
    op.create_dir("tree/empty/").await.unwrap();

    // Deleting a single file succeeds.
    op.delete("tree/sub/a.txt").await.unwrap();
    assert_eq!(
        op.stat("tree/sub/a.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // Deleting a non-existent path is idempotent.
    op.delete("tree/sub/does-not-exist.txt").await.unwrap();
    op.delete("no/such/path.txt").await.unwrap();

    // Deleting an empty directory without recursive succeeds.
    op.delete("tree/empty/").await.unwrap();
    assert_eq!(
        op.stat("tree/empty/").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // Non-recursive delete of a non-empty directory fails.
    let err = op.delete("tree/sub/").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::IsADirectory);

    // Recursive delete removes the entire tree.
    op.delete_with("tree/").recursive(true).await.unwrap();
    assert_eq!(
        op.stat("tree/").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        op.stat("tree/sub/b.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
}

#[tokio::test]
async fn rename_file_directory_overwrite_and_if_not_exists() {
    let (_tmp, op) = setup_operator(16).await;

    op.write("src/one.txt", "first").await.unwrap();
    op.write("src/two.txt", "second").await.unwrap();

    // Rename into a new directory auto-creates missing parents.
    op.rename("src/one.txt", "dst/deep/moved.txt")
        .await
        .unwrap();
    assert_eq!(
        op.stat("src/one.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        op.read("dst/deep/moved.txt").await.unwrap().to_vec(),
        b"first"
    );

    // rename with if_not_exists fails when destination exists.
    let err = op
        .rename_with("src/two.txt", "dst/deep/moved.txt")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(
        op.read("dst/deep/moved.txt").await.unwrap().to_vec(),
        b"first"
    );

    // Default rename overwrites an existing destination file.
    op.rename("src/two.txt", "dst/deep/moved.txt")
        .await
        .unwrap();
    assert_eq!(
        op.stat("src/two.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        op.read("dst/deep/moved.txt").await.unwrap().to_vec(),
        b"second"
    );

    // Renaming a file onto a directory fails with IsADirectory.
    op.create_dir("target_dir/").await.unwrap();
    let err = op
        .rename("dst/deep/moved.txt", "target_dir")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::IsADirectory);

    // Renaming a missing source fails with NotFound.
    let err = op.rename("missing.txt", "elsewhere.txt").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);

    // OpenDAL's Operator::rename rejects directory paths with IsADirectory.
    let err = op.rename("dst/", "moved_dst/").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::IsADirectory);

    // OpenDAL's Operator::rename rejects same-path renames with IsSameFile.
    let err = op
        .rename("dst/deep/moved.txt", "dst/deep/moved.txt")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::IsSameFile);
}

#[tokio::test]
async fn list_flat_and_recursive() {
    let (_tmp, op) = setup_operator(16).await;

    op.write("dir/top.txt", "top").await.unwrap();
    op.write("dir/sub/leaf.txt", "leaf").await.unwrap();

    let mut flat: Vec<(String, bool)> = op
        .list("dir/")
        .await
        .unwrap()
        .into_iter()
        .map(|e| (e.path().to_string(), e.metadata().is_dir()))
        .collect();
    flat.sort();
    assert_eq!(
        flat,
        vec![
            ("dir/sub/".to_string(), true),
            ("dir/top.txt".to_string(), false),
        ]
    );

    let mut recursive: Vec<String> = op
        .list_with("dir/")
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.metadata().is_file())
        .map(|e| e.path().to_string())
        .collect();
    recursive.sort();
    assert_eq!(
        recursive,
        vec!["dir/sub/leaf.txt".to_string(), "dir/top.txt".to_string()]
    );

    op.delete_with("dir/").recursive(true).await.unwrap();
    assert_eq!(
        op.stat("dir/").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
}

#[tokio::test]
async fn unsupported_ops_and_invalid_config() {
    let (_tmp, op) = setup_operator(16).await;

    op.write("a.txt", "hello").await.unwrap();
    let err = op.copy("a.txt", "b.txt").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let bad = Operator::new(
        QuarkBuilder::default()
            .coordinator_url("http://[::1]:50000")
            .block_size(0),
    );
    assert_eq!(bad.unwrap_err().kind(), ErrorKind::ConfigInvalid);
}
