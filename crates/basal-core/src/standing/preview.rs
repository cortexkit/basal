//! Historical package selection for dry runs, not permission to serve a version.

use rusqlite::{OptionalExtension, Transaction, params};

use crate::Result;

/// A package dry run can fall back to ordinary authored-flow selection on a miss.
#[derive(Debug)]
pub enum PreviewSelection {
    Package(PackagePreview),
    NoPackageCandidate,
    FixedParams,
    SettingsVersionMismatch,
}

#[derive(Debug)]
pub struct PackagePreview {
    pub version: u32,
    pub script: String,
    pub manifest: String,
    pub copy: Option<PreviewCopy>,
}

#[derive(Debug)]
pub struct PreviewCopy {
    pub owner: String,
    /// Stored JSON. A SQL NULL is missing; the JSON text `null` is a setting.
    pub values: Option<String>,
    pub guards: String,
}

struct CopyKey {
    package: String,
    version: u32,
    untimed: bool,
    catalog: bool,
    binding: PreviewCopy,
}

// Match the copy itself, even if its package bytes cannot be found, so fixed
// settings can refuse the request before source lookup. Serving joins also
// look for an eligible installation, which is not required for a preview.
const COPY: &str =
    "SELECT f.package,f.owner,f.approved_version,COALESCE(t.params,c.params,f.params),
        COALESCE(t.grant_guards,'[]'),t.flow_id IS NULL,c.flow_id IS NOT NULL
     FROM flows f LEFT JOIN template_instances t USING(flow_id)
     LEFT JOIN catalog_copies c ON c.flow_id=f.flow_id AND c.package=f.package
       AND c.agent_id=f.owner AND c.version=f.approved_version
     WHERE f.flow_id=?1 AND f.approved_version IS NOT NULL
       AND f.package IS NOT NULL AND f.owner IS NOT NULL";

const REGISTERED: &str = "SELECT version,script,manifest FROM package_versions
     WHERE package=?1 AND (?2 IS NULL OR version=?2) ORDER BY version DESC LIMIT 1";
const CATALOG: &str = "SELECT version,script,manifest FROM catalog_installs
     WHERE package=?1 AND (version=?2 OR (?2 IS NULL AND installed=1))";

pub(crate) fn select(
    tx: &Transaction<'_>,
    name: &str,
    requested: Option<u32>,
    params_present: bool,
) -> Result<PreviewSelection> {
    let copy = tx
        .query_row(COPY, [name], |r| {
            Ok(CopyKey {
                package: r.get(0)?,
                version: r.get(2)?,
                untimed: r.get(5)?,
                catalog: r.get(6)?,
                binding: PreviewCopy {
                    owner: r.get(1)?,
                    values: r.get(3)?,
                    guards: r.get(4)?,
                },
            })
        })
        .optional()?;
    if let Some(copy) = &copy
        && copy.binding.values.is_some()
    {
        if params_present {
            return Ok(PreviewSelection::FixedParams);
        }
        if copy.untimed && requested.is_some_and(|version| version != copy.version) {
            return Ok(PreviewSelection::SettingsVersionMismatch);
        }
    }

    let package = copy.as_ref().map_or(name, |copy| &copy.package);
    let version = requested.or_else(|| copy.as_ref().map(|copy| copy.version));
    // Unlike serving, Catalog copies and standalone names prefer Catalog bytes.
    let sources = if copy.as_ref().is_some_and(|copy| !copy.catalog) {
        [REGISTERED, CATALOG]
    } else {
        [CATALOG, REGISTERED]
    };
    for source in sources {
        let found = tx
            .query_row(source, params![package, version], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .optional()?;
        if let Some((version, script, manifest)) = found {
            return Ok(PreviewSelection::Package(PackagePreview {
                version,
                script,
                manifest,
                copy: copy.map(|copy| copy.binding),
            }));
        }
    }
    Ok(PreviewSelection::NoPackageCandidate)
}
