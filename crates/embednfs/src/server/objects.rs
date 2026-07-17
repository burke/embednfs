use embednfs_proto::{NfsFh4, NfsStat4};

use crate::fs::{FileSystem, FsError};
use crate::internal::{ObjectId, ServerObject};

use super::{NfsResult, NfsServer};

impl<F: FileSystem> NfsServer<F> {
    pub(super) async fn register_handle(&self, handle: &F::Handle) -> ObjectId {
        if let Some(id) = self.handle_to_object.read().await.get(handle).copied() {
            return id;
        }

        let mut handle_to_object = self.handle_to_object.write().await;
        if let Some(id) = handle_to_object.get(handle).copied() {
            return id;
        }

        let id = self
            .next_object_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _ = handle_to_object.insert(handle.clone(), id);
        let _ = self
            .object_to_handle
            .write()
            .await
            .insert(id, handle.clone());
        id
    }

    /// Register one directory reply's handles while holding each registry lock once.
    ///
    /// READDIR commonly returns hundreds of entries. Calling [`Self::register_handle`]
    /// for each one otherwise acquires and releases two async locks per entry even though
    /// the whole reply is already assembled in one task.
    pub(super) async fn register_handles(&self, handles: &[F::Handle]) -> Vec<ObjectId> {
        let mut handle_to_object = self.handle_to_object.write().await;
        let mut object_to_handle = self.object_to_handle.write().await;
        let mut ids = Vec::with_capacity(handles.len());
        for handle in handles {
            let id = match handle_to_object.get(handle).copied() {
                Some(id) => id,
                None => {
                    let id = self
                        .next_object_id
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let _ = handle_to_object.insert(handle.clone(), id);
                    let _ = object_to_handle.insert(id, handle.clone());
                    id
                }
            };
            ids.push(id);
        }
        ids
    }

    pub(super) async fn object_from_handle(&self, handle: &F::Handle) -> ServerObject {
        ServerObject::Fs(self.register_handle(handle).await)
    }

    pub(super) async fn root_object(&self) -> ServerObject {
        self.object_from_handle(&self.fs.root()).await
    }

    pub(super) async fn resolve_backend_handle(&self, object_id: ObjectId) -> NfsResult<F::Handle> {
        self.object_to_handle
            .read()
            .await
            .get(&object_id)
            .cloned()
            .ok_or(FsError::BadHandle)
    }

    #[expect(
        clippy::unused_async,
        reason = "kept async to match the surrounding server helper call pattern"
    )]
    pub(super) async fn resolve_object(
        &self,
        fh: &Option<NfsFh4>,
    ) -> Result<(NfsFh4, ServerObject), NfsStat4> {
        let fh = fh.clone().ok_or(NfsStat4::Nofilehandle)?;
        let object = self.state.fh_to_object(&fh).ok_or(NfsStat4::Stale)?;
        Ok((fh, object))
    }

    pub(super) async fn parent_change_after_xattr_mutation(
        &self,
        ctx: &crate::fs::RequestContext,
        parent: ObjectId,
    ) {
        let _ = self.getattr(ctx, parent).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn batch_registration_preserves_bijection_and_reuses_existing_ids() {
        let server = NfsServer::new(crate::MemFs::new());
        let handles = [41, 42, 41];

        let ids = server.register_handles(&handles).await;

        assert_eq!(ids.len(), handles.len());
        assert_eq!(ids[0], ids[2]);
        assert_ne!(ids[0], ids[1]);
        assert_eq!(server.handle_to_object.read().await.len(), 2);
        assert_eq!(server.object_to_handle.read().await.len(), 2);
        assert_eq!(server.register_handle(&41).await, ids[0]);
        assert_eq!(server.resolve_backend_handle(ids[1]).await, Ok(42));
    }
}
