//! Full and paginated object listings by prefix via `object-store-gcs`.

use super::{GcsClient, ListObjectsPage, ListedObject};

impl GcsClient {
    pub fn list_objects(&self, prefix: &str) -> Result<Vec<ListedObject>, String> {
        self.runtime.block_on(self.list_objects_async(prefix))
    }

    pub fn list_objects_page(
        &self,
        prefix: &str,
        page_token: Option<&str>,
    ) -> Result<ListObjectsPage, String> {
        self.runtime
            .block_on(self.list_objects_page_async(prefix, page_token))
    }

    pub async fn list_objects_async(&self, prefix: &str) -> Result<Vec<ListedObject>, String> {
        self.state
            .store
            .list_raw_all(prefix)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn list_objects_page_async(
        &self,
        prefix: &str,
        page_token: Option<&str>,
    ) -> Result<ListObjectsPage, String> {
        let page = self
            .state
            .store
            .list_raw_page(prefix, page_token)
            .await
            .map_err(|e| e.to_string())?;
        Ok(ListObjectsPage {
            objects: page.objects,
            next_page_token: page.next_page_token,
        })
    }
}
