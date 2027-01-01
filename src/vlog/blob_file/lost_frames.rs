// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The frames of a blob file that cannot be read back, found when a
//! compaction fails on one, so that its next run passes over them and records
//! the values they held as damaged.

use super::{
    BlobFile,
    frame::FrameKind,
    reader::{Reader, chunk_frames},
};
use crate::fs::{FsFile, FsOpenOptions};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

/// The frames of one blob file that cannot be read back, a chunked value's by
/// its head's number.
#[derive(Debug, Default)]
pub(crate) struct LostFrames(Vec<u32>);

impl LostFrames {
    /// Whether frame `frame` is one of them.
    pub(crate) fn contains(&self, frame: u32) -> bool {
        self.0.binary_search(&frame).is_ok()
    }

    /// Whether every frame of `other` is one of these.
    pub(crate) fn include(&self, other: &Self) -> bool {
        other.0.iter().all(|&frame| self.contains(frame))
    }
}

impl BlobFile {
    /// Has this view of a file pass over the frames found lost through another
    /// view of it.
    #[cfg(feature = "std")]
    pub(crate) fn keep_lost_frames_of(&self, other: &Self) {
        self.0.lost_frames.take_over(&other.0.lost_frames);
    }

    /// Where the lost frames from byte `from` on lie, each with the chunks it
    /// heads, an offset and a length each, ascending.
    #[cfg(feature = "std")]
    pub(crate) fn lost_extents_from(&self, from: u64) -> alloc::vec::Vec<(u64, u64)> {
        self.lost_frames()
            .map_or_else(Vec::new, |lost| self.extents_of(&lost, from))
    }

    /// The digest of the live rest with its frames that cannot be read back
    /// punched out, `None` when there is none. They are not kept as lost.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read.
    pub(crate) fn checksum_once_punched(&self) -> crate::Result<Option<crate::Checksum>> {
        let Some(lost) = self.search_lost_frames(&|_| {})? else {
            return Ok(None);
        };
        let from = self.live_data_start();
        let excised = self.extents_of(&lost, from);
        // Frames carry no parity: one is intact or lost.
        crate::file::checksum_from_with_zeroed(&*self.0.fs, &self.0.path, from, &[], &excised)
            .map(|digest| Some(crate::Checksum::from_raw(digest)))
    }

    /// Where the frames of `lost` from byte `from` on lie, as
    /// [`Self::lost_extents_from`] tells them.
    fn extents_of(&self, lost: &LostFrames, from: u64) -> Vec<(u64, u64)> {
        let frames = &self.0.frames;
        let extent = |&frame: &u32| {
            let (start, _) = self.frame_span(frame)?;
            let mut last = frame;
            while (last as usize) + 1 < self.frame_count() && frames.is_chunk(last as usize + 1) {
                last += 1;
            }
            let (_, end) = self.frame_span(last)?;
            (start >= from).then(|| (start, end - start))
        };
        lost.0.iter().filter_map(extent).collect()
    }

    /// Where the first live frame of the file that was punched out lies: one
    /// a tight-space pass gave up as damaged.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read.
    #[cfg(feature = "std")]
    pub(crate) fn first_excised_frame(&self) -> crate::Result<Option<u64>> {
        let file = self
            .0
            .fs
            .open(&self.0.path, &FsOpenOptions::new().read(true))?;
        let mut first = [0_u8; super::frame::FRAME_MAGIC.len()];
        for at in 0..self.frame_count() {
            // A frame number is a `u32`: the file has no more.
            let frame = u32::try_from(at).map_err(|_| super::reader::invalid_blob())?;
            if self.0.frames.is_chunk(at) {
                continue;
            }
            let span = self.frame_span(frame);
            let Some((start, end)) = span.filter(|&(start, _)| start >= self.0.live_data_start)
            else {
                continue;
            };
            // Only a frame that starts without the magic is read whole.
            if file.read_at(&mut first, start)? == first.len() && first != [0; 4] {
                continue;
            }
            let len = usize::try_from(end - start).map_err(|_| super::reader::invalid_blob())?;
            let bytes = crate::file::read_exact(&*file, start, len)?;
            if bytes.iter().all(|&byte| byte == 0) {
                return Ok(Some(start));
            }
        }
        Ok(None)
    }

    /// The frames [`Self::find_lost_frames`] found, `None` when it was never
    /// asked or found none.
    pub(crate) fn lost_frames(&self) -> Option<Arc<LostFrames>> {
        self.0.lost_frames.get()
    }

    /// Reads every live frame from the file, past the cache, and keeps those
    /// that fail twice as lost. Returns them, `None` when there is none.
    ///
    /// # Errors
    ///
    /// Fails, keeping nothing, when a read fails for a reason that is not the
    /// frame's own bytes.
    #[cfg(feature = "std")]
    pub(crate) fn find_lost_frames(&self) -> crate::Result<Option<Arc<LostFrames>>> {
        self.find_lost_frames_counting(&|_| {})
    }

    /// [`Self::find_lost_frames`], telling `read` the bytes of a frame each
    /// time it is read from the file, also when the search then fails.
    ///
    /// # Errors
    ///
    /// As [`Self::find_lost_frames`].
    pub(crate) fn find_lost_frames_counting(
        &self,
        read: &dyn Fn(u64),
    ) -> crate::Result<Option<Arc<LostFrames>>> {
        loop {
            let mark = self.0.lost_frames.begin_search();
            let lost = self.search_lost_frames(read)?.map(Arc::new);
            if self.0.lost_frames.keep(lost.clone(), mark) {
                return Ok(lost);
            }
        }
    }

    /// The frames that cannot be read back now, `count` told what is read.
    fn search_lost_frames(&self, count: &dyn Fn(u64)) -> crate::Result<Option<LostFrames>> {
        let known = self.lost_frames();
        let file = self
            .0
            .fs
            .open(&self.0.path, &FsOpenOptions::new().read(true))?;
        let mut lost = Vec::new();
        for at in 0..self.frame_count() {
            // Checked with its head.
            if self.0.frames.is_chunk(at) {
                continue;
            }
            // A handle names a frame by a `u32`: the file has no more.
            let frame = u32::try_from(at).map_err(|_| super::reader::invalid_blob())?;
            if !self.holds_frame(frame) {
                continue;
            }
            let Some(error) = self.damage_in(&*file, frame, count)? else {
                continue;
            };
            if !known.as_ref().is_some_and(|known| known.contains(frame)) {
                log::error!(
                    "blob file {} at {}: the frame at offset {} cannot be read back ({error}); a \
                     compaction records its values as damaged",
                    self.id(),
                    self.path().display(),
                    self.frame_span(frame).map_or(0, |(start, _)| start),
                );
            }
            lost.push(frame);
        }
        Ok((!lost.is_empty()).then_some(LostFrames(lost)))
    }

    /// Why frame `frame`, with the chunks it heads, cannot be read back,
    /// `None` when it can. One that fails once and is then read is not
    /// damaged.
    fn damage_in(
        &self,
        file: &dyn FsFile,
        frame: u32,
        count: &dyn Fn(u64),
    ) -> crate::Result<Option<crate::Error>> {
        let mut damage = None;
        for _ in 0..2 {
            match self.read_whole(file, frame, count) {
                Ok(()) => return Ok(None),
                Err(e) if e.is_block_damage() => damage = Some(e),
                Err(e) => return Err(e),
            }
        }
        Ok(damage)
    }

    /// Reads, checks and decodes frame `frame` and the chunks it heads,
    /// `count` told the bytes of each before they are checked.
    fn read_whole(&self, file: &dyn FsFile, frame: u32, count: &dyn Fn(u64)) -> crate::Result<()> {
        let reader = Reader::new(self, file);
        let stored = reader.read_frame_bytes(frame)?;
        count(stored.len() as u64);
        let decoded = Reader::decode(self, &stored, &mut 0)?;
        if decoded.header.kind == FrameKind::Head {
            for (at, chunk) in (0_u32..).zip(chunk_frames(&decoded, frame, self.frame_count())?) {
                let stored = reader.read_frame_bytes(chunk)?;
                count(stored.len() as u64);
                Reader::decode_chunk(self, &decoded, at, &stored, &mut 0)?;
            }
        }
        Ok(())
    }
}
