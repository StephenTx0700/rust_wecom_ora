use std::fs;
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

const OUTPUT_NAMESPACE: &str = "wecom-sessions";

/// An implicit authorization is limited to one persistent bridge conversation.
/// The configured root itself is never authorized.
#[derive(Debug, Clone)]
pub(crate) struct ScopedOutputRoot {
    path: PathBuf,
    canonical: PathBuf,
}

fn safe_absolute_shape(path: &Path) -> bool {
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }
    if path.components().any(|component| match component {
        Component::Normal(name) => name.to_str().map_or(true,|n| {
            if n.chars().any(char::is_control) {return true;}
            #[cfg(windows)]
            if n.contains(':') || n.ends_with(['.',' ']) {
                // Alternate data streams and Win32 trailing-dot/space aliases are
                // not eligible for implicit authorization.
                return true;
            }
            false
        }),
        _ => false,
    }) { return false; }
    #[cfg(windows)]
    if !matches!(path.components().next(), Some(Component::Prefix(p))
        if matches!(p.kind(), std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_))) {
        // Implicit local output authorization does not cover network shares/device namespaces.
        return false;
    }
    true
}

fn is_link_or_reparse(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() { return true; }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // FILE_ATTRIBUTE_REPARSE_POINT also catches junctions/mounts not classified as symlinks.
        if meta.file_attributes() & 0x400 != 0 { return true; }
    }
    false
}

/// Check the supplied path, not just its canonical destination: an in-tree symlink
/// is not an implicit scoped artifact. Recheck every ancestor to catch junctions.
fn checked_existing(path: &Path, directory: bool) -> Option<PathBuf> {
    if !safe_absolute_shape(path) { return None; }
    for (i, ancestor) in path.ancestors().filter(|p| p.is_absolute()).enumerate() {
        let meta = fs::symlink_metadata(ancestor).ok()?;
        if is_link_or_reparse(&meta) || (if i == 0 && !directory { !meta.is_file() } else { !meta.is_dir() }) {
            return None;
        }
    }
    fs::canonicalize(path).ok()
}

fn valid_session_id(id: &str) -> bool {
    let Some(raw) = id.strip_prefix("orca-") else { return false; };
    Uuid::parse_str(raw).is_ok_and(|uuid| uuid.hyphenated().to_string() == raw)
}

/// Existing, ordinary local configured root. Fail closed for relative, missing,
/// reparse/symlink, sensitive or ambiguous paths. No root creation is performed.
pub(crate) fn configured_output_root(configured: &str) -> Option<PathBuf> {
    let configured = configured.trim();
    if configured.is_empty() || configured.chars().any(|c| c.is_control() || matches!(c, '`' | '[' | ']')) {
        return None;
    }
    let root = PathBuf::from(configured);
    root.file_name()?; // disallow a filesystem root
    let canonical = checked_existing(&root, true)?;
    if !crate::orca::safe_scoped_output_directory(&canonical) { return None; }
    Some(canonical)
}

fn checked_child(parent: &Path, name: &str, create: bool) -> Option<PathBuf> {
    let parent_canonical = checked_existing(parent, true)?;
    let child = parent.join(name);
    match fs::symlink_metadata(&child) {
        Ok(meta) if is_link_or_reparse(&meta) || !meta.is_dir() => return None,
        Ok(_) => {},
        Err(e) if create && e.kind() == std::io::ErrorKind::NotFound => {
            match fs::create_dir(&child) {
                Ok(()) => {},
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {},
                Err(_) => return None,
            }
        }
        Err(_) => return None,
    }
    let canonical = checked_existing(&child, true)?;
    if checked_existing(parent, true)? != parent_canonical ||
       canonical.parent() != Some(parent_canonical.as_path()) {
        return None;
    }
    Some(child)
}

impl ScopedOutputRoot {
    /// Only dispatch may create the two fixed subdirectories. Recovery/replay must
    /// find an already-existing, currently valid authorization.
    pub(crate) fn for_session(configured: &str, session_id: &str, create: bool) -> Option<Self> {
        if !valid_session_id(session_id) { return None; }
        let root = PathBuf::from(configured.trim());
        let original = configured_output_root(configured)?;
        let namespace = checked_child(&root, OUTPUT_NAMESPACE, create)?;
        let path = checked_child(&namespace, session_id, create)?;
        if configured_output_root(configured)? != original { return None; }
        let canonical = checked_existing(&path, true)?;
        if !canonical.starts_with(&original) || !crate::orca::safe_scoped_output_directory(&canonical) {
            return None;
        }
        Some(Self { path, canonical })
    }

    pub(crate) fn path(&self) -> &Path { &self.path }

    fn unchanged(&self) -> bool {
        checked_existing(&self.path, true).as_deref() == Some(self.canonical.as_path())
    }

    pub(crate) fn allows_file(&self, supplied: &Path, canonical: &Path) -> bool {
        self.unchanged() && canonical.starts_with(&self.canonical) &&
            checked_existing(supplied, false).as_deref() == Some(canonical) &&
            canonical != self.canonical
    }

    /// Snapshot replay of an already deleted file: authorize only the currently
    /// existing safe parent, never follow a dangling link or relax name checks.
    pub(crate) fn allows_missing_snapshot(&self, path: &Path) -> bool {
        if !safe_absolute_shape(path) || !self.unchanged() { return false; }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else { return false; };
        if crate::orca::is_sensitive_file_name(name) { return false; }
        if !matches!(fs::symlink_metadata(path),Err(e) if e.kind()==std::io::ErrorKind::NotFound) {
            return false;
        }
        path.parent().and_then(|p| checked_existing(p, true))
            .is_some_and(|p| p.starts_with(&self.canonical) && crate::orca::safe_scoped_output_directory(&p))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_file_marks_allow_only_current_conversation_and_explicit_roots() {
        use crate::orca::{parse_file_marks_ordered,validate_outgoing_file_path,FileMarkPolicy};
        let temp=tempfile::tempdir().unwrap();
        let base=fs::canonicalize(temp.path()).unwrap();
        let id=format!("orca-{}",Uuid::new_v4());
        let other_id=format!("orca-{}",Uuid::new_v4());
        let root=base.join("artifacts");
        fs::create_dir(&root).unwrap();
        let root_text=root.to_str().unwrap();
        let own=ScopedOutputRoot::for_session(root_text,&id,true).unwrap();
        let other=ScopedOutputRoot::for_session(root_text,&other_id,true).unwrap();
        let allowed=own.path().join("report.txt");
        let parent=root.join("root-report.txt");
        let foreign=other.path().join("report.txt");
        let sensitive=own.path().join("config.toml");
        let oversize=own.path().join("large.bin");
        for p in [&allowed,&parent,&foreign,&sensitive] { fs::write(p,b"report").unwrap(); }
        fs::write(&oversize,vec![0u8;20]).unwrap();
        let policy=FileMarkPolicy::for_bridge(&base.join("attachments").join(&id),10,&[])
            .with_session_output(root_text,&id);
        let text=format!("FILE: {}\nFILE: {}\nFILE: {}\nFILE: {}\nFILE: {}\n",
            allowed.display(),parent.display(),foreign.display(),sensitive.display(),oversize.display());
        let marks=parse_file_marks_ordered(&text,&policy,false);
        assert_eq!(marks.items.len(),1);
        assert_eq!(marks.blocked,4);
        assert!(validate_outgoing_file_path(&allowed,&policy).is_ok());
        assert!(validate_outgoing_file_path(&own.path().join("..").join(&other_id).join("report.txt"),&policy).is_err());
        assert!(policy.allowed_roots.iter().all(|r|r!=&root));
        assert!(validate_outgoing_file_path(&allowed,&FileMarkPolicy::for_bridge(&base.join("attachments").join(&other_id),10,&[]).with_session_output(root_text,&other_id)).is_err());
        let explicit=FileMarkPolicy::for_bridge(&base.join("attachments").join(&id),10,&[root_text.into()]).with_session_output(root_text,&id);
        assert!(validate_outgoing_file_path(&parent,&explicit).is_ok(),"explicit admin authorization preserved");
        assert!(validate_outgoing_file_path(&sensitive,&explicit).is_err());
        fs::remove_file(&allowed).unwrap();
        assert!(policy.permits_missing_snapshot(&allowed));
        assert!(!policy.permits_missing_snapshot(&parent));
        fs::remove_file(&foreign).unwrap();
        assert!(!policy.permits_missing_snapshot(&foreign));
    }

    /// On Windows, junction creation works without symlink developer-mode privilege.
    fn dir_alias(alias:&Path,target:&Path) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(target,alias).unwrap();
        #[cfg(windows)]
        if std::os::windows::fs::symlink_dir(target,alias).is_err() {
            assert!(std::process::Command::new("cmd.exe").args(["/C","mklink","/J"])
                .arg(alias).arg(target).output().unwrap().status.success(),"create test junction");
        }
    }

    #[test]
    fn scoped_output_rejects_reparse_aliases_and_replaced_session_root() {
        use crate::orca::{validate_outgoing_file_path,FileMarkPolicy};
        let temp=tempfile::tempdir().unwrap();
        let base=fs::canonicalize(temp.path()).unwrap();
        let id=format!("orca-{}",Uuid::new_v4());
        let other_id=format!("orca-{}",Uuid::new_v4());
        let output=base.join("out");
        fs::create_dir(&output).unwrap();
        let root=output.to_str().unwrap();
        let own=ScopedOutputRoot::for_session(root,&id,true).unwrap();
        let other=ScopedOutputRoot::for_session(root,&other_id,true).unwrap();
        let outside=other.path().join("foreign.txt");
        fs::write(&outside,b"foreign").unwrap();
        let policy=FileMarkPolicy::for_bridge(&base.join("attachments"),1024,&[]).with_session_output(root,&id);
        let nested=own.path().join("alias");
        dir_alias(&nested,other.path());
        assert!(validate_outgoing_file_path(&nested.join("foreign.txt"),&policy).is_err());
        let inner=own.path().join("inner");
        fs::create_dir(&inner).unwrap();
        fs::write(inner.join("safe.txt"),b"safe").unwrap();
        let inside_alias=own.path().join("inside-alias");
        dir_alias(&inside_alias,&inner);
        assert!(validate_outgoing_file_path(&inside_alias.join("safe.txt"),&policy).is_err(),"reject even in-scope link");
        let moved=own.path().with_file_name("old-scope");
        fs::rename(own.path(),&moved).unwrap();
        dir_alias(own.path(),other.path());
        assert!(ScopedOutputRoot::for_session(root,&id,false).is_none());
        assert!(ScopedOutputRoot::for_session(root,&id,true).is_none());
        assert!(validate_outgoing_file_path(&own.path().join("foreign.txt"),&policy).is_err());
        assert!(!policy.permits_missing_snapshot(&own.path().join("removed.txt")));
    }

    #[test]
    fn scope_creation_requires_absolute_existing_root_and_canonical_uuid() {
        let temp=tempfile::tempdir().unwrap();
        let base=fs::canonicalize(temp.path()).unwrap();
        let session=format!("orca-{}",Uuid::new_v4());
        assert!(ScopedOutputRoot::for_session("",&session,true).is_none());
        assert!(ScopedOutputRoot::for_session("relative",&session,true).is_none());
        assert!(ScopedOutputRoot::for_session(base.join("missing").to_str().unwrap(),&session,true).is_none());
        let text=base.to_str().unwrap();
        assert!(ScopedOutputRoot::for_session(text,"orca-../escape",true).is_none());
        assert!(ScopedOutputRoot::for_session(text,&session,false).is_none());
        let scope=ScopedOutputRoot::for_session(text,&session,true).unwrap();
        assert_eq!(scope.path(),base.join(OUTPUT_NAMESPACE).join(&session));
        assert_eq!(ScopedOutputRoot::for_session(text,&session,false).unwrap().path(),scope.path());
    }
}
