use rusqlite::{Transaction, params};

use super::Removal;
use crate::Result;

#[derive(Clone, Copy)]
pub(crate) enum CopiedSource {
    Ordinary,
    CatalogCopy,
    CatalogInstance,
}

impl CopiedSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::CatalogCopy => "catalog_copy",
            Self::CatalogInstance => "catalog_instance",
        }
    }
}

pub(super) fn contains(
    tx: &Transaction<'_>,
    removal: &Removal<'_>,
    source: CopiedSource,
) -> Result<bool> {
    Ok(tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM undo_copied_installs WHERE flow_id=?1 AND version=?2 AND source=?3 AND install_id=?4)",
    )?.query_row(params![removal.flow, removal.version.get(), source.as_str(), removal.install_id], |row| row.get(0))?)
}

pub(super) fn for_removal(
    tx: &Transaction<'_>,
    flow: &str,
    target: Option<(u32, CopiedSource)>,
    mut record: impl FnMut(&str, u32, bool) -> Result<()>,
) -> Result<()> {
    let columns = "SELECT install_id,version,source='catalog_copy' FROM undo_copied_installs";
    let mut statement;
    let mut rows = if let Some((version, source)) = target {
        statement = tx.prepare_cached(&format!(
            "{columns} WHERE flow_id=?1 AND version=?2 AND source=?3 ORDER BY install_id"
        ))?;
        statement.query(params![flow, version, source.as_str()])?
    } else {
        statement = tx.prepare_cached(&format!(
            "{columns} WHERE flow_id=?1 ORDER BY version,source,install_id"
        ))?;
        statement.query([flow])?
    };
    while let Some(row) = rows.next()? {
        let install_id: String = row.get(0)?;
        record(&install_id, row.get(1)?, row.get(2)?)?;
    }
    Ok(())
}

pub(super) fn save(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "INSERT INTO undo_copied_installs(flow_id,version,source,install_id)
         SELECT flow_id,version,'catalog_copy',serving_install_id FROM catalog_copies
         WHERE serving_had_statements=1 AND serving_install_id IS NOT NULL AND version IS NOT NULL",
        [],
    )?;
    // Both the serving install and its card can hold copied installation IDs.
    // These can differ if the card attempt ended or was replaced.
    let ordinary = tx.prepare(
        "SELECT i.flow_id,i.version,i.install_id,i.manifest FROM installs i WHERE i.install_id IS NOT NULL
         UNION SELECT c.flow_id,c.version,c.install_id,i.manifest FROM install_cards c
             JOIN installs i USING (flow_id,version) WHERE c.install_id IS NOT NULL",
    )?;
    save_manifests(
        tx,
        ordinary,
        CopiedSource::Ordinary,
        crate::stored_secret::has_secrets,
    )?;

    let instances = tx.prepare(
        "SELECT i.flow_id,i.version,i.install_id,p.manifest FROM instance_install_ids i
         JOIN flows f USING (flow_id) JOIN package_versions p ON p.package=f.package AND p.version=i.version
         UNION SELECT i.flow_id,i.version,i.install_id,p.manifest FROM instance_install_ids i
         JOIN flows f USING (flow_id) JOIN catalog_installs p ON p.package=f.package AND p.version=i.version",
    )?;
    save_manifests(
        tx,
        instances,
        CopiedSource::CatalogInstance,
        |text, _, _| has_provider_secrets(text),
    )
}

fn save_manifests(
    tx: &Transaction<'_>,
    mut rows: rusqlite::Statement<'_>,
    source: CopiedSource,
    has_secrets: impl Fn(&str, &str, u32) -> bool,
) -> Result<()> {
    let mut rows = rows.query([])?;
    let mut save = tx.prepare_cached(
        "INSERT INTO undo_copied_installs(flow_id,version,source,install_id) VALUES (?1,?2,?3,?4)
         ON CONFLICT DO NOTHING",
    )?;
    while let Some(row) = rows.next()? {
        let flow: String = row.get(0)?;
        let version: u32 = row.get(1)?;
        let install_id: String = row.get(2)?;
        let manifest: String = row.get(3)?;
        if has_secrets(&manifest, &flow, version) {
            save.execute(params![flow, version, source.as_str(), install_id])?;
        }
    }
    Ok(())
}

pub(crate) fn has_provider_secrets(text: &str) -> bool {
    (text.contains("secrets") || text.contains('\\'))
        && crate::manifest::Manifest::parse_stored(text)
            .is_ok_and(|manifest| manifest.has_provider_secrets())
}
