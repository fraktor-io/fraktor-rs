// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `ZstdDecompressor`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDecompressor.scala:68-145`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_domain::compression::ZstdFinishDecision;
use fraktor_stream_port::zstd::{ZstdCodecFactoryPort, ZstdDecompressContextPort};

use crate::kernel::{
  attributes::Attributes,
  compression::{
    codec_call,
    zstd::{dictionary_bytes, ZstdDecompressionSettings, ZstdError},
  },
  error::StreamError,
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Decompresses zstd frames into chunks of at most `max_bytes_per_chunk` bytes; it fails with
/// `Truncated zstd stream` when the input ends inside a frame.
#[derive(Clone)]
pub struct ZstdDecompressorStage {
  factory: Arc<dyn ZstdCodecFactoryPort>,
  max_bytes_per_chunk: usize,
  window_log_max: i32,
  dictionary: Option<Vec<u8>>,
  attributes: Attributes,
}

impl ZstdDecompressorStage {
  /// A reusable decoder with `settings`; each materialization allocates its own zstd context and
  /// loads the dictionary into it.
  ///
  /// # Errors
  /// Returns `IllegalArgumentError` for a dictionary slice outside the dictionary or an unpaired
  /// offset and length (`ZstdDecompressor.dictionaryBytes`).
  pub fn new(
    factory: Arc<dyn ZstdCodecFactoryPort>,
    settings: &ZstdDecompressionSettings,
  ) -> Result<Self, StreamError> {
    let dictionary = settings.dictionary().map(dictionary_bytes).transpose()?;
    Ok(Self {
      factory,
      max_bytes_per_chunk: settings.max_bytes_per_chunk() as usize,
      window_log_max: settings.window_log_max(),
      dictionary,
      attributes: Attributes::name("zstdDecompress"),
    })
  }
}

struct ZstdDecoderState {
  context: Option<Box<dyn ZstdDecompressContextPort>>,
  output: Vec<u8>,
  /// The fragment being decompressed, consumed up to `input_offset`.
  input: ByteString,
  input_offset: usize,
  /// The fragments behind `input`, each over one shared array.
  fragments: VecDeque<ByteString>,
  output_pending: bool,
  frame_complete: bool,
}

impl ZstdDecoderState {
  /// Queues the fragments of `element`, which the codec takes one at a time.
  fn queue(&mut self, element: ByteString) {
    if element.as_non_empty_byte_slices().nth(1).is_none() {
      self.fragments.push_back(element);
      return;
    }
    let mut rest = element.iterator();
    let fragments = element.as_non_empty_byte_slices().map_while(|fragment| rest.get_byte_string(fragment.len()));
    self.fragments.extend(fragments);
  }

  fn has_input(&mut self) -> bool {
    while self.input.is_empty() {
      match self.fragments.pop_front() {
        | Some(fragment) => self.input = fragment,
        | None => return false,
      }
    }
    true
  }

  fn decompress(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      if self.has_input() || self.output_pending {
        let context = self.context.as_mut().ok_or_else(|| StreamError::from_message("the zstd context is closed"))?;
        let input = self.input.as_non_empty_byte_slices().next().unwrap_or_default();
        let unread = &input[self.input_offset..];
        let progress = codec_call(|| context.decompress_stream(unread, &mut self.output))?;
        self.input_offset += progress.consumed;
        if self.input_offset == input.len() {
          self.input = ByteString::empty();
          self.input_offset = 0;
        }
        self.frame_complete = progress.frame_complete;
        self.output_pending =
          ZstdFinishDecision::output_pending(progress.frame_complete, progress.produced == self.output.len());
        if progress.produced > 0 {
          let chunk = ByteString::from_array(&self.output, 0, progress.produced);
          return cx.push(OutletId::new(0), chunk).map_err(StreamError::from_protocol);
        }
      } else if cx.is_closed_in(InletId::new(0)) {
        self.finish(cx);
        return Ok(());
      } else {
        return cx.pull(InletId::new(0)).map_err(StreamError::from_protocol);
      }
    }
  }

  fn finish(&self, cx: &mut StageContext<'_>) {
    match ZstdFinishDecision::finish(self.frame_complete) {
      | ZstdFinishDecision::Complete => cx.complete_stage(),
      | _ => cx.fail_stage(StreamError::from_error(ZstdError::new("Truncated zstd stream"))),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let has_input = self.has_input();
    match ZstdFinishDecision::on_upstream_finish(
      has_input,
      self.output_pending,
      self.frame_complete,
      cx.is_available_out(OutletId::new(0)),
    ) {
      | ZstdFinishDecision::Decompress => self.decompress(cx),
      | ZstdFinishDecision::Wait => Ok(()),
      | _ => {
        self.finish(cx);
        Ok(())
      },
    }
  }

  fn close(&mut self) {
    if let Some(mut context) = self.context.take() {
      context.close();
    }
  }
}

struct ZstdDecoderInHandler {
  state: SharedCore<ZstdDecoderState>,
}

impl InHandler for ZstdDecoderInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| {
      state.queue(element);
      state.decompress(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.on_upstream_finish(cx))
  }
}

struct ZstdDecoderOutHandler {
  state: SharedCore<ZstdDecoderState>,
}

impl OutHandler for ZstdDecoderOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.decompress(cx))
  }
}

impl FlowStage for ZstdDecompressorStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let mut context = self.factory.new_decompress_context();
    let setup = (|| {
      if self.window_log_max != 0 {
        codec_call(|| context.set_window_log_max(self.window_log_max))?;
      }
      if let Some(dictionary) = &self.dictionary {
        codec_call(|| context.load_dictionary(dictionary))?;
      }
      Ok::<(), StreamError>(())
    })();
    let setup_failure = match setup {
      | Ok(()) => None,
      | Err(error) => {
        context.close();
        Some(error)
      },
    };
    let state = SharedCore::new(
      ZstdDecoderState {
        context: if setup_failure.is_none() { Some(context) } else { None },
        output: vec![0; self.max_bytes_per_chunk],
        input: ByteString::empty(),
        input_offset: 0,
        fragments: VecDeque::new(),
        output_pending: false,
        frame_complete: true,
      },
      "ZstdDecompressor",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("ZstdDecompressor");
    logic.set_attributes(&effective);
    if let Some(error) = setup_failure {
      logic.set_pre_start(move |cx| {
        cx.fail_stage(error);
        Ok(())
      });
    }
    logic.set_in_handler(0, Box::new(ZstdDecoderInHandler { state: state.clone() }));
    logic.set_out_handler(0, Box::new(ZstdDecoderOutHandler { state: state.clone() }));
    logic.set_post_stop_fallible(move || state.run(|state| StreamError::catching(|| state.close())));
    Ok((logic, NotUsed))
  }
}
