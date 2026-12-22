//! `GpuAssembler` must not give a slot back to the NIC while the GPU may still
//! read it. Checked by stopping the GPU stream altogether.
//!
//! Keep this the only test in this file, so that it has a process to itself:
//! some CUDA calls (such as loading a module) wait for every stream while
//! blocking other threads' calls, and would deadlock with the stopped one.

mod common;

use std::ffi::c_void;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cudarc::driver::result as cu_result;
use cudarc::driver::{CudaContext, CudaStream};
use rxring::header::{PACKETS_PER_FRAME, PAYLOAD_BYTES};
use rxring::scenario::perfect_stream;
use rxverbs::{GpuAssembler, GpuFrame};

use common::{GpuLandingRing, packet};

/// Stops a CUDA stream from getting any further until dropped
struct Gate(Arc<AtomicBool>);

impl Gate {
    fn close(stream: &CudaStream) -> Self {
        unsafe extern "C" fn wait_for_open(open: *mut c_void) {
            // SAFETY: the pointer came from Arc::into_raw, for this one call
            let open = unsafe { Arc::from_raw(open.cast::<AtomicBool>()) };
            while !open.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        let open = Arc::new(AtomicBool::new(false));
        let arg = Arc::into_raw(open.clone()).cast_mut().cast();
        unsafe {
            cu_result::stream::launch_host_function(stream.cu_stream(), wait_for_open, arg).unwrap()
        };
        Gate(open)
    }
}

impl Drop for Gate {
    // On drop, so that a failed assertion does not leave the stream stuck
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn no_slot_is_given_back_before_the_gpu_is_done() {
    let Ok(ctx) = CudaContext::new(0) else {
        eprintln!("skipping: no CUDA device");
        return;
    };
    let stream = ctx.new_stream().unwrap();
    let ring = GpuLandingRing::new(&stream, 4 * PACKETS_PER_FRAME);
    let mut asm = GpuAssembler::new(ring, stream.clone()).unwrap();
    let mut arrivals = perfect_stream(1, 4);
    arrivals.swap(70, 71); // the second frame has to be gathered
    let mut in_place = Vec::new();
    let mut sink = |f: &GpuFrame<'_>| {
        in_place.push(f.in_place);
        Ok(())
    };

    let gate = Gate::close(&stream);
    let mut payload = vec![0u8; PAYLOAD_BYTES];
    for a in &arrivals {
        let h = packet(a, &mut payload);
        let k = asm.ring_mut().land(&h, &payload);
        asm.on_completion(k);
        asm.process(&mut sink).unwrap();
        // Every frame so far is still waiting for the GPU
        assert_eq!(asm.ring().released, 0, "after slot {k}");
    }
    assert!(asm.ring().is_full());
    assert_eq!(asm.in_flight(), 4);

    drop(gate);
    asm.end_acquisition(&mut sink).unwrap();
    assert_eq!(asm.ring().released, asm.ring().landed);
    assert_eq!(in_place, [true, false, true, true]);
}
