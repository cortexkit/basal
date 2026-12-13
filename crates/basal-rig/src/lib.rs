//! Test support for basal's isolated rig, ckdev-flows (`script/flows-rig.sh`), and
//! nothing else. The rig's binaries include:
//!
//! - `ck-callosum-stub`, placed on the rig as `ckdev-callosum`: a module with
//!   the reserved id `callosum`, the only principal prefrontal and basal
//!   treat as the operator. It exists only to answer consent cards (and to
//!   carry the few operator-only calls the suite needs) on the rig.
//! - `ckdev-broca-carrier`, supervised as `broca`: accepts the hired head's
//!   first note and carries head-scoped fixture calls without a model.
//! - `ckdev-routing-standin`: advertises the rig's one model to Prefrontal's
//!   hire check without contacting a model catalog.
//! - `ckdev-repo-standin`: supplies Prefrontal's head plan with one repository
//!   read tool backed by an embedded fixture.
//! - `basal-rig-contract`, run by `script/flows-rig.sh test`: the live
//!   contract suite against the real prefrontal.
//!
//! - [`client`]: management calls over the rig's daemon, scoped or not.
//! - [`stores`]: read-only views of core's and basal's stores.
//! - [`flows`]: the manifests and scripts the suite installs.

pub mod carrier;
pub mod client;
pub mod flows;
pub mod packages;
pub mod stores;
