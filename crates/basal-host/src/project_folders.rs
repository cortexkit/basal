//! The folders of the projects registered on this computer, as an approved
//! bound for `path` and `repo` template parameters.
//!
//! Agents and Projects registers any folder a person picks, including the home
//! folder or a whole drive. A bound that wide would let an automation read
//! everything, so [`ProjectFolders::from_registered`] drops such folders, along
//! with every folder that overlaps CortexKit's own files.

use std::path::{Path, PathBuf};

use crate::builtins::{canonical_root, canonical_root_soon, expand_home, resolved_path};

/// Registered project folders that may bound a parameter, each in its canonical
/// spelling (see [`canonical_root`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectFolders(Vec<PathBuf>);

impl ProjectFolders {
    /// Keeps the folders in `registered` that exist and are narrow enough to be
    /// a bound. An error means this computer's own folders couldn't be
    /// determined, so nothing could be checked against them.
    pub fn from_registered(registered: &[String]) -> Result<Self, String> {
        Ok(Self::select(registered, &Excluded::of_this_computer()?))
    }

    /// A folder on a drive that doesn't answer is kept as it is spelled. Leaving
    /// it out would say that the project is gone, and waiting for it would hold up
    /// the automations in all other projects. This can't widen access: every access
    /// resolves its path again, and a resolved path never lies under a spelling that
    /// goes through a symlink.
    fn select(registered: &[String], excluded: &Excluded) -> Self {
        let mut folders: Vec<PathBuf> = registered
            .iter()
            .filter_map(|path| match canonical_root_soon(path) {
                Some(real) => real.filter(|folder| folder.is_dir()),
                None => expand_home(path),
            })
            .filter(|folder| !excluded.covers(folder))
            .collect();
        folders.sort_unstable();
        folders.dedup();
        Self(folders)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The folders that `path` is in. `path` must be canonical.
    pub fn containing<'a>(&'a self, path: &'a Path) -> impl Iterator<Item = &'a Path> {
        self.0
            .iter()
            .map(PathBuf::as_path)
            .filter(move |folder| path.starts_with(folder))
    }

    /// Whether `folder`, a canonical path, is still one of these folders and
    /// still resolves to itself. The second check catches a folder that was
    /// moved away or replaced by a symlink after the list was read. If the
    /// folder's drive doesn't answer, that is left to the access that follows: its
    /// resolved path must lie under this same spelling.
    pub fn still_has(&self, folder: &str) -> bool {
        self.0.iter().any(|known| known == Path::new(folder))
            && canonical_root_soon(folder)
                .is_none_or(|real| real.is_some_and(|real| real == Path::new(folder)))
    }
}

/// Folders too wide or too private to bound a parameter.
struct Excluded {
    home: PathBuf,
    cortexkit: Vec<PathBuf>,
}

impl Excluded {
    fn of_this_computer() -> Result<Self, String> {
        let home = canonical_root("~").ok_or("the home folder can't be resolved")?;
        let cortexkit = [
            cortexkit_paths::cortexkit_data_dir(),
            cortexkit_paths::cortexkit_state_dir(),
            cortexkit_paths::cortexkit_config_dir(),
        ]
        .into_iter()
        .map(|dir| {
            let dir = dir.map_err(|error| error.to_string())?;
            // One that doesn't exist yet still resolves through its parents, so
            // a project folder that would contain it is excluded already.
            dir.to_str()
                .and_then(resolved_path)
                .ok_or_else(|| format!("{} can't be resolved", dir.display()))
        })
        .collect::<Result<_, _>>()?;
        Ok(Self { home, cortexkit })
    }

    /// Whether canonical `folder` is a filesystem, drive or share root, is the
    /// home folder or above it, or overlaps CortexKit's own folders.
    fn covers(&self, folder: &Path) -> bool {
        volume_root(folder)
            || self.home.starts_with(folder)
            || self
                .cortexkit
                .iter()
                .any(|own| own.starts_with(folder) || folder.starts_with(own))
    }
}

/// `/`, a Windows drive root, or a macOS path that names a whole volume.
/// Windows shares never get here: [`canonical_root`] refuses their spelling.
fn volume_root(folder: &Path) -> bool {
    if folder.parent().is_none() {
        return true;
    }
    if cfg!(windows) {
        return false;
    }
    // macOS mounts drives and network shares at `/Volumes/<name>`.
    // `/System/Volumes` holds second spellings of the startup disk, such as
    // `/System/Volumes/Data/Users`, which the home check can't recognize.
    folder.starts_with("/System/Volumes")
        || folder == Path::new("/Volumes")
        || folder.parent() == Some(Path::new("/Volumes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "basal-project-folders-{tag}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(canonical_root(path.to_str().unwrap()).unwrap())
        }

        fn dir(&self, name: &str) -> String {
            // Joined by component, so Windows gets its own separators.
            let path = self.0.join(name.split('/').collect::<PathBuf>());
            std::fs::create_dir_all(&path).unwrap();
            path.to_str().unwrap().to_owned()
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn excluded(home: &str, cortexkit: &[&str]) -> Excluded {
        Excluded {
            home: home.into(),
            cortexkit: cortexkit.iter().map(PathBuf::from).collect(),
        }
    }

    fn kept(registered: &[&str], excluded: &Excluded) -> Vec<String> {
        let registered: Vec<_> = registered.iter().map(|path| (*path).to_owned()).collect();
        ProjectFolders::select(&registered, excluded)
            .0
            .iter()
            .map(|path| path.to_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn home_and_everything_above_it_never_count() {
        let s = Scratch::new("home");
        let home = s.dir("users/person");
        let project = s.dir("users/person/code/app");
        let sibling = s.dir("shared/app");
        let excluded = excluded(&home, &[]);
        assert_eq!(
            kept(
                &[
                    &s.dir("users"),
                    &home,
                    &project,
                    &sibling,
                    s.0.to_str().unwrap()
                ],
                &excluded
            ),
            [sibling, project]
        );
    }

    #[test]
    fn folders_that_overlap_cortexkits_own_never_count() {
        let s = Scratch::new("own");
        let home = s.dir("home");
        let own = s.dir("home/.local/share/cortexkit");
        let missing = s.0.join("home/.config/cortexkit");
        let around_missing = s.dir("home/.config");
        let similar = s.dir("home/.local/share/cortexkit-notes");
        let excluded = excluded(&home, &[&own, missing.to_str().unwrap()]);
        assert_eq!(
            kept(
                &[
                    &own,
                    &s.dir("home/.local/share"),
                    &s.dir("home/.local/share/cortexkit/basal"),
                    &around_missing,
                    &similar,
                ],
                &excluded
            ),
            [similar]
        );
    }

    #[test]
    fn drive_and_filesystem_roots_never_count() {
        let s = Scratch::new("roots");
        // Neither home nor CortexKit is under these roots, so only the rule
        // about volume roots can exclude them.
        let elsewhere = excluded("elsewhere", &[]);
        let root = s.0.ancestors().last().unwrap().to_str().unwrap();
        assert_eq!(kept(&[root], &elsewhere), [""; 0]);
        #[cfg(unix)]
        for (path, whole_volume) in [
            ("/", true),
            ("/Volumes", true),
            ("/Volumes/Backup", true),
            ("/Volumes/Backup/app", false),
            ("/System/Volumes/Data/Users/person", true),
            ("/srv/app", false),
        ] {
            assert_eq!(volume_root(Path::new(path)), whole_volume, "{path}");
        }
        #[cfg(windows)]
        for (path, whole_volume) in [(r"C:\", true), (r"D:\", true), (r"D:\app", false)] {
            assert_eq!(volume_root(Path::new(path)), whole_volume, "{path}");
        }
    }

    #[test]
    fn missing_folders_and_files_never_count_and_spellings_are_merged() {
        let s = Scratch::new("spelling");
        let app = s.dir("app");
        let file = s.0.join("file");
        std::fs::write(&file, "").unwrap();
        let roundabout = s.0.join("app").join("..").join("app");
        assert_eq!(
            kept(
                &[
                    &app,
                    roundabout.to_str().unwrap(),
                    s.0.join("missing").to_str().unwrap(),
                    file.to_str().unwrap(),
                ],
                &excluded(&s.dir("home"), &[])
            ),
            [app]
        );
    }

    #[test]
    fn a_project_on_a_drive_that_does_not_answer_stays_a_project() {
        use crate::builtins::limit_test_support::{hold, with_limit};
        let s = Scratch::new("no-answer");
        let (app, gone, home) = (s.dir("app"), s.dir("nas"), s.dir("home"));
        let excluded = excluded(&home, &[]);
        let held = [hold(&gone), hold(&home)];
        let folders = with_limit(std::time::Duration::from_millis(50), || {
            let folders =
                ProjectFolders::select(&[app.clone(), gone.clone(), home.clone()], &excluded);
            assert!(folders.still_has(&gone));
            folders
        });
        drop(held);
        // The home folder never counts, whether its drive answers or not.
        assert_eq!(folders.0, [PathBuf::from(&app), PathBuf::from(&gone)]);
        assert!(folders.still_has(&app));
    }

    #[test]
    fn the_checks_use_this_computers_own_folders() {
        let home = canonical_root("~").unwrap();
        let folders = ProjectFolders::from_registered(&[home.to_str().unwrap().into()]).unwrap();
        assert!(folders.is_empty());
        let own = Excluded::of_this_computer().unwrap().cortexkit;
        assert_eq!(own.len(), 3);
        assert!(own.iter().all(|dir| dir.ends_with("cortexkit")), "{own:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_folder_replaced_by_a_symlink_is_no_longer_the_registered_one() {
        let s = Scratch::new("swap");
        let app = s.dir("app");
        let other = s.dir("other");
        let excluded = excluded(&s.dir("home"), &[]);
        let folders = ProjectFolders::select(std::slice::from_ref(&app), &excluded);
        assert!(folders.still_has(&app));
        assert!(!folders.still_has(&other));
        std::fs::remove_dir(&app).unwrap();
        std::os::unix::fs::symlink(&other, &app).unwrap();
        // The list read before the swap doesn't vouch for the new target, and
        // a new list holds the target instead of the recorded spelling.
        assert!(!folders.still_has(&app));
        assert_eq!(kept(&[&app], &excluded), [other]);
    }
}
