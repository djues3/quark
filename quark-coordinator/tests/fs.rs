use std::time::SystemTime;

use quark_coordinator::{INodeId, storage::*};

#[tokio::test]
async fn test_create_directory_success() {
    let mut fs = FileSystem::default();

    // Should successfully create a directory
    let result = fs.create_directory("/test/");
    assert!(result.is_ok());

    // Should be able to retrieve the created directory
    let inode = fs.get_inode("/test/").unwrap();
    assert_eq!(inode.name, "test");
    assert!(matches!(inode.kind, INodeKind::Directory { .. }));
}

#[tokio::test]
async fn test_cannot_get_inode() {
    let fs = FileSystem::default();

    let result = fs.get_inode("/nonexistent");

    assert!(matches!(result.unwrap_err(), FileError::NotFound));
}

#[tokio::test]
async fn test_create_nested_directories() {
    let mut fs = FileSystem::default();

    fs.create_directory("/parent/").unwrap();

    fs.create_directory("/parent/child1/").unwrap();
    fs.create_directory("/parent/child2/").unwrap();

    // Verify both children exist
    let child1 = fs.get_inode("/parent/child1/").unwrap();
    let child2 = fs.get_inode("/parent/child2/").unwrap();

    assert_eq!(child1.name, "child1");
    assert_eq!(child2.name, "child2");
    assert!(matches!(child1.kind, INodeKind::Directory { .. }));
    assert!(matches!(child2.kind, INodeKind::Directory { .. }));
}

#[tokio::test]
async fn test_create_file_success() {
    let mut fs = FileSystem::default();

    // Create a file
    let result = fs.create_file("/test.txt");
    assert!(result.is_ok());

    // Should be able to retrieve the created file
    let inode = fs.get_inode("/test.txt").unwrap();
    assert_eq!(inode.name, "test.txt");
    assert!(matches!(inode.kind, INodeKind::File { .. }));
}

#[tokio::test]
async fn test_create_file_in_directory() {
    let mut fs = FileSystem::default();

    fs.create_directory("/docs/").unwrap();

    fs.create_file("/docs/readme.txt").unwrap();

    let file_inode = fs.get_inode("/docs/readme.txt").unwrap();
    assert_eq!(file_inode.name, "readme.txt");
    assert!(matches!(file_inode.kind, INodeKind::File { .. }));
}

#[tokio::test]
async fn test_cannot_traverse_through_file() {
    let mut fs = FileSystem::default();

    fs.create_file("/document.txt").unwrap();

    // Try to create a directory "inside" the file - should fail with FileAsParent
    let result = fs.create_directory("/document.txt/subfolder/");
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), FileError::FileAsParent));

    // Try to create a directory by traversing through the file - should fail with TraversalError
    let result = fs.create_directory("/document.txt/subfolder/abc/");
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        FileError::TraversalError(TraversalError::WalkThroughFile)
    ));

    // Try to create a file "inside" the file - should also fail with TraversalError
    let result = fs.create_file("/document.txt/another.txt/another.txt");
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        FileError::TraversalError(TraversalError::WalkThroughFile)
    ));
}

#[tokio::test]
async fn test_path_validation() {
    let mut fs = FileSystem::default();

    // Non-absolute paths should fail
    let result = fs.create_directory("relative/path/");
    assert!(matches!(result.unwrap_err(), FileError::PathError(..)));

    // Directory paths must end with /
    let result = fs.create_directory("/no-trailing-slash");
    assert!(result.is_ok());

    // File paths must NOT end with /
    let result = fs.create_file("/file-with-slash/");
    assert!(matches!(result.unwrap_err(), FileError::FileError));
}

#[tokio::test]
async fn test_parent_must_exist() {
    let mut fs = FileSystem::default();

    let result = fs.create_directory("/nonexistent/child/");
    assert!(result.is_err());

    let result = fs.create_file("/nonexistent/file.txt");
    assert!(result.is_err());
}

#[tokio::test]
async fn test_cannot_create_duplicate() {
    let mut fs = FileSystem::default();

    // Create directory
    fs.create_directory("/test/").unwrap();

    // Try to create same directory again - should fail
    let result = fs.create_directory("/test/");
    assert!(matches!(result.unwrap_err(), FileError::AlreadyExists));

    // Try to create file with same name - should also fail
    let result = fs.create_file("/test");
    assert!(matches!(result.unwrap_err(), FileError::AlreadyExists));
}

#[tokio::test]
async fn test_complex_filesystem_structure() {
    let mut fs = FileSystem::default();

    fs.create_directory("/abcd/").unwrap();
    fs.create_directory("/abcd/a/").unwrap();
    fs.create_directory("/abcd/b/").unwrap();
    fs.create_file("/abcd.exe").unwrap();

    let abcd_dir = fs.get_inode("/abcd/").unwrap();
    let a_dir = fs.get_inode("/abcd/a/").unwrap();
    let b_dir = fs.get_inode("/abcd/b/").unwrap();
    let exe_file = fs.get_inode("/abcd.exe").unwrap();

    assert!(matches!(abcd_dir.kind, INodeKind::Directory { .. }));
    assert!(matches!(a_dir.kind, INodeKind::Directory { .. }));
    assert!(matches!(b_dir.kind, INodeKind::Directory { .. }));
    assert!(matches!(exe_file.kind, INodeKind::File { .. }));

    // Test error cases from original
    let result = fs.create_directory("/abcd.exe/b/");
    assert!(matches!(result.unwrap_err(), FileError::FileAsParent));

    let result = fs.create_file("/abcd.exe/b.exe");
    assert!(matches!(result.unwrap_err(), FileError::FileAsParent));
}

async fn setup_basic_fs() -> FileSystem {
    let mut fs = FileSystem::default();
    fs.create_directory("/tmp/").unwrap();
    fs.create_directory("/home/").unwrap();
    fs.create_directory("/etc/").unwrap();
    fs.create_file("/etc/config").unwrap();
    fs
}

#[tokio::test]
async fn test_with_setup_helper() {
    let fs = setup_basic_fs().await;

    let tmp_dir = fs.get_inode("/tmp/").unwrap();
    let config_file = fs.get_inode("/etc/config").unwrap();

    assert_eq!(tmp_dir.name, "tmp");
    assert_eq!(config_file.name, "config");
}

#[tokio::test]
async fn test_list_directory_with_mixed_content() {
    let mut fs = FileSystem::default();

    // Create a directory with files and subdirectories
    fs.create_directory("/projects/").unwrap();
    fs.create_file("/projects/readme.txt").unwrap();
    fs.create_file("/projects/config.json").unwrap();
    fs.create_directory("/projects/src/").unwrap();
    fs.create_directory("/projects/docs/").unwrap();

    // Add some content to subdirectories to test child_count
    fs.create_file("/projects/src/main.rs").unwrap();
    fs.create_file("/projects/src/lib.rs").unwrap();

    // List the directory
    let entries = fs.list_directory("/projects/").unwrap();

    // Should have 4 entries
    assert_eq!(entries.len(), 4);

    // Convert to a map for easier testing
    let entry_map: std::collections::HashMap<String, &DirectoryEntry> =
        entries.iter().map(|e| (e.name.clone(), e)).collect();

    // Verify files
    let readme = entry_map.get("readme.txt").unwrap();
    assert_eq!(readme.name, "readme.txt");
    assert!(matches!(
        readme.entry_type,
        EntryType::File { ref blocks } if blocks.is_empty()
    ));

    let config = entry_map.get("config.json").unwrap();
    assert_eq!(config.name, "config.json");
    assert!(matches!(
        config.entry_type,
        EntryType::File { ref blocks } if blocks.is_empty()
    ));

    // Verify directories
    let src_dir = entry_map.get("src").unwrap();
    assert_eq!(src_dir.name, "src");
    assert!(matches!(
        src_dir.entry_type,
        EntryType::Directory { child_count: 2 }
    ));

    let docs_dir = entry_map.get("docs").unwrap();
    assert_eq!(docs_dir.name, "docs");
    assert!(matches!(
        docs_dir.entry_type,
        EntryType::Directory { child_count: 0 }
    ));

    // Verify all entries have valid IDs and timestamps
    for entry in &entries {
        assert_ne!(entry.id.0, uuid::Uuid::nil());
        assert!(entry.created_at <= SystemTime::now());
        assert!(entry.modified_at <= SystemTime::now());
    }
}

#[tokio::test]
async fn test_list_empty_directory() {
    let mut fs = FileSystem::default();
    fs.create_directory("/empty/").unwrap();

    let entries = fs.list_directory("/empty/").unwrap();
    assert_eq!(entries.len(), 0);
}

#[tokio::test]
async fn test_list_root_directory() {
    let mut fs = FileSystem::default();

    // Add some items to root
    fs.create_directory("/home/").unwrap();
    fs.create_directory("/etc/").unwrap();
    fs.create_file("/boot.cfg").unwrap();

    let entries = fs.list_directory("/").unwrap();
    assert_eq!(entries.len(), 3);

    let names: std::collections::HashSet<String> = entries.iter().map(|e| e.name.clone()).collect();

    assert!(names.contains("home"));
    assert!(names.contains("etc"));
    assert!(names.contains("boot.cfg"));
}

#[tokio::test]
async fn test_list_directory_error_on_file() {
    let mut fs = FileSystem::default();
    fs.create_file("/not_a_directory.txt").unwrap();

    let result = fs.list_directory("/not_a_directory.txt");
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), FileError::DirectoryError));
}

#[tokio::test]
async fn test_list_nonexistent_directory() {
    let fs = FileSystem::default();

    let result = fs.list_directory("/does_not_exist/");
    assert!(result.is_err());
    // Should fail during path traversal
}

#[tokio::test]
async fn test_list_directory_entry_types_are_correct() {
    let mut fs = FileSystem::default();

    // Create nested structure to verify child counts
    fs.create_directory("/test/").unwrap();
    fs.create_directory("/test/subdir1/").unwrap();
    fs.create_directory("/test/subdir2/").unwrap();
    fs.create_file("/test/file1.txt").unwrap();

    // Add files to subdir1
    fs.create_file("/test/subdir1/nested1.txt").unwrap();
    fs.create_file("/test/subdir1/nested2.txt").unwrap();
    fs.create_file("/test/subdir1/nested3.txt").unwrap();

    let entries = fs.list_directory("/test/").unwrap();

    for entry in &entries {
        match &entry.name[..] {
            "subdir1" => {
                assert!(matches!(
                    entry.entry_type,
                    EntryType::Directory { child_count: 3 }
                ));
            }
            "subdir2" => {
                assert!(matches!(
                    entry.entry_type,
                    EntryType::Directory { child_count: 0 }
                ));
            }
            "file1.txt" => {
                assert!(matches!(
                    entry.entry_type,
                    EntryType::File { ref blocks } if blocks.is_empty()
                ));
            }
            _ => panic!("Unexpected entry: {}", entry.name),
        }
    }
}

#[tokio::test]
async fn test_list_directory_preserves_timestamps() {
    let mut fs = FileSystem::default();

    let before_creation = SystemTime::now();
    fs.create_directory("/timestamped/").unwrap();
    fs.create_file("/timestamped/file.txt").unwrap();
    let after_creation = SystemTime::now();

    let entries = fs.list_directory("/timestamped/").unwrap();
    assert_eq!(entries.len(), 1);

    let file_entry = &entries[0];
    assert!(file_entry.created_at >= before_creation);
    assert!(file_entry.created_at <= after_creation);
    assert!(file_entry.modified_at >= before_creation);
    assert!(file_entry.modified_at <= after_creation);
}

#[tokio::test]
async fn test_list_directory_ids_are_unique() {
    let mut fs = FileSystem::default();

    fs.create_directory("/unique_test/").unwrap();
    fs.create_file("/unique_test/file1.txt").unwrap();
    fs.create_file("/unique_test/file2.txt").unwrap();
    fs.create_directory("/unique_test/subdir/").unwrap();

    let entries = fs.list_directory("/unique_test/").unwrap();

    let ids: std::collections::HashSet<INodeId> = entries.iter().map(|e| e.id).collect();

    // All IDs should be unique
    assert_eq!(ids.len(), entries.len());

    // No ID should be nil
    for id in &ids {
        assert_ne!(id.0, uuid::Uuid::nil());
    }
}

#[tokio::test]
async fn test_list_directory_with_trailing_slash_variations() {
    let mut fs = FileSystem::default();

    fs.create_directory("/testdir/").unwrap();
    fs.create_file("/testdir/file.txt").unwrap();

    let entries1 = fs.list_directory("/testdir/").unwrap();
    let entries2 = fs.list_directory("/testdir").unwrap();

    assert_eq!(entries1.len(), entries2.len());
    assert_eq!(entries1[0].name, entries2[0].name);
    assert_eq!(entries1[0].id, entries2[0].id);
}

// -- ls no longer maintains iteration order
// the test is commented out instead of deleted
// because I might decide to make ls maintain iteration order in the future
// #[tokio::test]
// async fn test_list_directory_maintains_iteration_order() {
//     let fs = FileSystem::default();
//
//     // Create initial directory structure in a specific order
//     fs.create_directory("/ordered/").unwrap();
//     fs.create_directory("/ordered/apple/").unwrap();
//     fs.create_directory("/ordered/banana/").unwrap();
//     fs.create_directory("/ordered/cherry/").unwrap();
//     fs.create_directory("/ordered/date/").unwrap();
//     fs.create_directory("/ordered/elderberry/").unwrap();
//
//     // First listing
//     let entries_before = fs.list_directory("/ordered/").unwrap();
//     let names_before: Vec<String> = entries_before.iter().map(|e| e.name.clone()).collect();
//
//     // Should be in alphabetical order due to BTreeMap
//     assert_eq!(
//         names_before,
//         vec!["apple", "banana", "cherry", "date", "elderberry"]
//     );
//
//     // Add a new directory that should appear in the middle alphabetically
//     fs.create_directory("/ordered/coconut/").unwrap();
//
//     // Second listing
//     let entries_after = fs.list_directory("/ordered/").unwrap();
//     let names_after: Vec<String> = entries_after.iter().map(|e| e.name.clone()).collect();
//
//     // New order should include coconut in the right position
//     assert_eq!(
//         names_after,
//         vec![
//             "apple",
//             "banana",
//             "cherry",
//             "coconut", // <- New directory inserted here
//             "date",
//             "elderberry"
//         ]
//     );
//
//     // Verify that all original entries are still present with same metadata
//     let original_entries_map: std::collections::HashMap<String, &DirectoryEntry> =
//         entries_before.iter().map(|e| (e.name.clone(), e)).collect();
//     let new_entries_map: std::collections::HashMap<String, &DirectoryEntry> =
//         entries_after.iter().map(|e| (e.name.clone(), e)).collect();
//
//     for (name, original_entry) in original_entries_map {
//         let current_entry = new_entries_map
//             .get(&name)
//             .unwrap_or_else(|| panic!("Original entry '{}' should still exist", name));
//
//         // Same ID, timestamps, and type
//         assert_eq!(original_entry.id, current_entry.id);
//         assert_eq!(original_entry.created_at, current_entry.created_at);
//         assert_eq!(original_entry.modified_at, current_entry.modified_at);
//         assert!(matches!(
//             (&original_entry.entry_type, &current_entry.entry_type),
//             (EntryType::File { .. }, EntryType::File { .. })
//                 | (EntryType::Directory { .. }, EntryType::Directory { .. })
//         ));
//     }
//
//     // Verify the new entry exists and is correct
//     let coconut_entry = new_entries_map.get("coconut").unwrap();
//     assert!(matches!(
//         coconut_entry.entry_type,
//         EntryType::Directory { child_count: 0 }
//     ));
// }
//
#[tokio::test]
async fn test_stat_fail() {
    let mut fs = FileSystem::default();

    fs.create_directory("/testdir/").unwrap();
    fs.create_file("/testdir/file.txt").unwrap();

    let res = fs.stat("/teGtdir/");
    assert!(matches!(res.unwrap_err(), FileError::NotFound));
}

#[tokio::test]
async fn test_stat_success() {
    let mut fs = FileSystem::default();

    fs.create_directory("/testdir/").unwrap();
    fs.create_file("/testdir/file.txt").unwrap();

    let res = fs.stat("/testdir");
    assert!(matches!(
        res.unwrap().entry_type,
        EntryType::Directory { .. }
    ));

    let res = fs.stat("/testdir/file.txt");
    assert!(matches!(res.unwrap().entry_type, EntryType::File { .. }));
}

#[tokio::test]
async fn test_delete_file() {
    let mut fs = FileSystem::default();

    fs.create_file("/document.txt").unwrap();

    let blocks = fs.delete("/document.txt", false).unwrap();
    assert!(blocks.is_empty()); // New file has no blocks yet

    // Verify file is gone
    let result = fs.get_inode("/document.txt");
    assert!(result.is_err());
}

#[tokio::test]
async fn test_delete_empty_directory_without_recursive() {
    let mut fs = FileSystem::default();

    fs.create_directory("/empty/").unwrap();

    // Should fail - directories require recursive flag
    let result = fs.delete("/empty/", false);
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), FileError::NonRecursiveDelete));

    // Verify directory still exists
    let inode = fs.get_inode("/empty/").unwrap();
    assert!(matches!(inode.kind, INodeKind::Directory { .. }));
}

#[tokio::test]
async fn test_delete_empty_directory_with_recursive() {
    let mut fs = FileSystem::default();

    fs.create_directory("/empty/").unwrap();

    fs.delete("/empty/", true).unwrap();

    // Verify directory is gone
    let result = fs.get_inode("/empty/");
    assert!(result.is_err());
}

#[tokio::test]
async fn test_delete_non_empty_directory_without_recursive() {
    let mut fs = FileSystem::default();

    fs.create_directory("/docs/").unwrap();
    fs.create_file("/docs/readme.txt").unwrap();

    // Should fail - non-empty directory without recursive
    let result = fs.delete("/docs/", false);
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), FileError::NonRecursiveDelete));

    // Verify directory and file still exist
    assert!(fs.get_inode("/docs/").is_ok());
    assert!(fs.get_inode("/docs/readme.txt").is_ok());
}

#[tokio::test]
async fn test_delete_non_empty_directory_with_recursive() {
    let mut fs = FileSystem::default();

    fs.create_directory("/docs/").unwrap();
    fs.create_file("/docs/readme.txt").unwrap();
    fs.create_file("/docs/guide.txt").unwrap();

    fs.delete("/docs/", true).unwrap();

    // Verify directory and all files are gone
    assert!(fs.get_inode("/docs/").is_err());
    assert!(fs.get_inode("/docs/readme.txt").is_err());
    assert!(fs.get_inode("/docs/guide.txt").is_err());
}

#[tokio::test]
async fn test_delete_nested_directories() {
    let mut fs = FileSystem::default();

    fs.create_directory("/a/").unwrap();
    fs.create_directory("/a/b/").unwrap();
    fs.create_directory("/a/b/c/").unwrap();
    fs.create_file("/a/b/c/file.txt").unwrap();
    fs.create_file("/a/file1.txt").unwrap();

    fs.delete("/a/", true).unwrap();

    // Verify entire tree is gone
    assert!(fs.get_inode("/a/").is_err());
    assert!(fs.get_inode("/a/b/").is_err());
    assert!(fs.get_inode("/a/b/c/").is_err());
    assert!(fs.get_inode("/a/b/c/file.txt").is_err());
    assert!(fs.get_inode("/a/file1.txt").is_err());
}

#[tokio::test]
async fn test_delete_root_fails() {
    let mut fs = FileSystem::default();

    let result = fs.delete("/", true);
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), FileError::CannotDeleteRoot));
}

#[tokio::test]
async fn test_delete_nonexistent_path() {
    let mut fs = FileSystem::default();

    let result = fs.delete("/nonexistent.txt", false);
    assert!(result.is_err());
}

#[tokio::test]
async fn test_delete_file_in_nested_directory() {
    let mut fs = FileSystem::default();

    fs.create_directory("/docs/").unwrap();
    fs.create_directory("/docs/guides/").unwrap();
    fs.create_file("/docs/guides/setup.txt").unwrap();

    fs.delete("/docs/guides/setup.txt", false).unwrap();

    // Verify only the file is gone, directories remain
    assert!(fs.get_inode("/docs/").is_ok());
    assert!(fs.get_inode("/docs/guides/").is_ok());
    assert!(fs.get_inode("/docs/guides/setup.txt").is_err());
}

#[tokio::test]
async fn test_delete_preserves_siblings() {
    let mut fs = FileSystem::default();

    fs.create_directory("/parent/").unwrap();
    fs.create_file("/parent/file1.txt").unwrap();
    fs.create_file("/parent/file2.txt").unwrap();
    fs.create_directory("/parent/subdir/").unwrap();

    fs.delete("/parent/file1.txt", false).unwrap();

    // Verify siblings still exist
    assert!(fs.get_inode("/parent/").is_ok());
    assert!(fs.get_inode("/parent/file2.txt").is_ok());
    assert!(fs.get_inode("/parent/subdir/").is_ok());
    assert!(fs.get_inode("/parent/file1.txt").is_err());
}
