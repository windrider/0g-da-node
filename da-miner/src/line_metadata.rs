use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use ethers::types::U256;
use std::time::Instant;
use storage::{
    blob_status_db::{BlobStatus, BlobStatusDB},
    slice_db::{BlobInfo, SliceDB, SliceIndex},
};

use crate::{line_candidate::LineCandidate, mine::calculate_line_quality, watcher::SampleTask};

type EpochInfo = BTreeSet<BlobInfo>;

#[derive(Default)]
pub(crate) struct LineMetadata {
    data: BTreeMap<u64, EpochInfo>,
    epoch_to_fetch: BTreeSet<u64>,
}

impl LineMetadata {
    pub fn needs_fetch(&self) -> bool {
        !self.epoch_to_fetch.is_empty()
    }

    pub fn set_epoch_range(&mut self, start_epoch: u64, end_epoch: u64) {
        // Retain keys in [start_epoch, end_epoch]
        let mut data = std::mem::take(&mut self.data);
        let mut data = data.split_off(&start_epoch);
        data.split_off(&(end_epoch + 1));
        self.data = data;

        // Keep empty epochs in fetch queue as well, otherwise an epoch fetched too early
        // (before blobs arrive) will never be refreshed.
        self.epoch_to_fetch = (start_epoch..=end_epoch)
            .filter(|x| self.data.get(x).map_or(true, |epoch_info| epoch_info.is_empty()))
            .collect();

        info!(
            start_epoch,
            end_epoch,
            to_fetch_epoches = self.epoch_to_fetch.len(),
            "Update metadata for epoches"
        );
    }

    pub async fn fetch_epoch(
        &mut self,
        db: &(impl SliceDB + BlobStatusDB),
        duration: Duration,
    ) -> Result<(), String> {
        let deadline = Instant::now() + duration;
        let mut empty_epoch_refetched = false;

        while Instant::now() < deadline {
            let next_epoch = if let Some(x) = self.epoch_to_fetch.pop_first() {
                x
            } else if !empty_epoch_refetched {
                if let Some((&epoch, _)) = self.data.iter().find(|(_, info)| info.is_empty()) {
                    empty_epoch_refetched = true;
                    epoch
                } else {
                    break;
                }
            } else {
                break;
            };

            // Allow re-fetching epochs that were previously fetched but had no data
            if let Some(epoch_info) = self.data.get(&next_epoch) {
                if !epoch_info.is_empty() {
                    continue; // Skip only if we have actual data
                }
                // If epoch_info is empty, we'll re-fetch it in case data was added later
            }

            debug!(load_epoch = next_epoch, "Load metadata for epoch");

            let epoch_info = db
                .get_epoch_info(next_epoch)
                .await
                .map_err(|e| format!("Fail to fetch epoch {}: {:?}", next_epoch, e))?;

            // Only keep blobs whose commitment is already verified on chain.
            // This prevents stage1/stage2 from generating candidates that will be
            // deterministically rejected later by commitmentExists().
            let mut verified_epoch_info = BTreeSet::new();
            for blob in epoch_info.into_iter() {
                let status = db
                    .get_blob_status(next_epoch, blob.quorum_id, blob.storage_root)
                    .await
                    .map_err(|e| {
                        format!(
                            "Fail to fetch blob status for epoch {} quorum {} root {:X?}: {:?}",
                            next_epoch, blob.quorum_id, blob.storage_root, e
                        )
                    })?;
                if matches!(status, Some(BlobStatus::VERIFIED)) {
                    verified_epoch_info.insert(blob);
                }
            }

            self.data.insert(next_epoch, verified_epoch_info);
        }
        Ok(())
    }

    pub fn iter_next_epoch(
        &self,
        start_epoch: u64,
        num_batch: usize,
        task: SampleTask,
    ) -> (Vec<LineCandidate>, Option<u64>) {
        debug!(start_epoch, "DA data size {}", self.data.len());
        if self
            .data
            .last_key_value()
            .map_or(true, |(&epoch, _)| epoch < start_epoch)
        {
            return (vec![], None);
        }

        let mut answer = vec![];
        let mut last_epoch = 0;

        let mut max_quality = [0u8; 32];
        task.podas_target.to_big_endian(&mut max_quality);

        let mut cnt = 0usize;

        for (&epoch, blobs) in self.data.range(start_epoch..).take(num_batch) {
            for blob in blobs.iter() {
                let quorum_id = blob.quorum_id;
                let storage_root = blob.storage_root;
                for &index in &blob.indicies {
                    let line_quality = calculate_line_quality(
                        task.sample_seed,
                        epoch,
                        quorum_id,
                        storage_root,
                        index,
                    );
                    cnt += 1;
                    if line_quality <= max_quality {
                        answer.push(LineCandidate::new(
                            SliceIndex {
                                epoch,
                                quorum_id,
                                storage_root,
                                index: index as u64,
                            },
                            task,
                            U256::from_big_endian(&line_quality),
                        ));
                    }
                }
            }
            last_epoch = epoch;
        }

        debug!("{:?} lines processed", cnt);

        (answer, Some(last_epoch))
    }
}
