//! Spike S1 / CORE-007 acceptance 8: 100 000-call bridge latency stress test (`#[ignore]`).

use std::time::{Duration, Instant};

use ouro_ipc::{Bus, BusKind, CallOpts, IpcConfig, Target};
use ouro_test::dbus::TestBus;
use zbus::interface;

struct FastEcho;

#[interface(name = "tech.moins.Test.Fast1")]
impl FastEcho {
    fn ping(&self, x: u32) -> u32 {
        x
    }
}

fn percentile_us(sorted_ns: &[u128], pct: usize) -> f64 {
    let idx = ((sorted_ns.len() - 1) * pct) / 100;
    sorted_ns[idx] as f64 / 1_000.0
}

#[test]
#[ignore = "100k-call stress bench (CORE-007 acceptance 8 / Spike S1)"]
fn stress_100k_bridge_latency_seq_and_8_threads() {
    ouro_test::require_plain_allocator().expect("plain allocator required for stress");
    let tb = TestBus::session_like().expect("TestBus");
    let ex = ouro_test::exec();

    let addr = tb.address.clone();
    let _svc = ex
        .run(
            async move {
                zbus::connection::Builder::address(addr.as_str())
                    .serve_at("/tech/moins/Test/Fast", FastEcho)
                    .name("tech.moins.Test.Fast")
                    .build()
                    .await
            },
            Duration::from_secs(5),
        )
        .expect("exec::run")
        .expect("serve FastEcho");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(ex, BusKind::Address(tb.address.clone()), &cfg).expect("Bus::connect");
    let t = Target {
        dest: "tech.moins.Test.Fast",
        path: "/tech/moins/Test/Fast",
        iface: "tech.moins.Test.Fast1",
        what: "stress",
    };

    // Warm up
    for i in 0..200u32 {
        let r: u32 = bus
            .call(&t, "Ping", &(i,), CallOpts::DEFAULT)
            .expect("warmup");
        assert_eq!(r, i);
    }

    // 1. Direct await baseline inside Exec (10 000 calls)
    let baseline_n = 10_000u32;
    let direct_samples: Vec<u128> = bus
        .with(
            CallOpts::DEFAULT.with_timeout(ouro_ipc::CallTimeout::Ms(60_000)),
            move |conn| async move {
                let proxy: zbus::Proxy<'_> = zbus::proxy::Builder::new(&conn)
                    .destination("tech.moins.Test.Fast")
                    .path("/tech/moins/Test/Fast")
                    .interface("tech.moins.Test.Fast1")
                    .cache_properties(zbus::proxy::CacheProperties::No)
                    .build()
                    .await?;
                let mut samples = Vec::with_capacity(baseline_n as usize);
                for i in 0..baseline_n {
                    let t0 = Instant::now();
                    let r: u32 = proxy
                        .call_with_flags("Ping", zbus::proxy::MethodFlags::NO_AUTO_START, &(i,))
                        .await?
                        .unwrap_or(0);
                    assert_eq!(r, i);
                    samples.push(t0.elapsed().as_nanos());
                }
                Ok(samples)
            },
        )
        .expect("direct baseline");
    let mut direct_sorted = direct_samples;
    direct_sorted.sort_unstable();
    let direct_p50 = percentile_us(&direct_sorted, 50);
    let direct_p99 = percentile_us(&direct_sorted, 99);

    // 2. Sequential 100 000 sync Bus::call
    let total_seq = 100_000u32;
    let mut seq_samples = Vec::with_capacity(total_seq as usize);
    for i in 0..total_seq {
        let t0 = Instant::now();
        let r: u32 = bus
            .call(&t, "Ping", &(i,), CallOpts::DEFAULT)
            .expect("seq call");
        assert_eq!(r, i);
        seq_samples.push(t0.elapsed().as_nanos());
    }
    seq_samples.sort_unstable();
    let seq_p50 = percentile_us(&seq_samples, 50);
    let seq_p99 = percentile_us(&seq_samples, 99);
    let overhead_p50 = (seq_p50 - direct_p50).max(0.0);

    // 3. 8 threads x 12 500 = 100 000 concurrent sync Bus::call
    let per_thread = 12_500u32;
    let handles: Vec<_> = (0..8u32)
        .map(|tid| {
            let b = bus.clone();
            std::thread::spawn(move || {
                let mut samples = Vec::with_capacity(per_thread as usize);
                for i in 0..per_thread {
                    let v = tid * per_thread + i;
                    let t0 = Instant::now();
                    let r: u32 = b
                        .call(&t, "Ping", &(v,), CallOpts::DEFAULT)
                        .expect("mt call");
                    assert_eq!(r, v);
                    samples.push(t0.elapsed().as_nanos());
                }
                samples
            })
        })
        .collect();
    let mut mt_samples = Vec::with_capacity(100_000);
    for h in handles {
        mt_samples.extend(h.join().expect("worker join"));
    }
    mt_samples.sort_unstable();
    let mt_p50 = percentile_us(&mt_samples, 50);
    let mt_p99 = percentile_us(&mt_samples, 99);

    println!(
        "S1_BENCH direct_p50_us={direct_p50:.2} direct_p99_us={direct_p99:.2} \
         seq_p50_us={seq_p50:.2} seq_p99_us={seq_p99:.2} bridge_overhead_p50_us={overhead_p50:.2} \
         mt8_p50_us={mt_p50:.2} mt8_p99_us={mt_p99:.2}"
    );
    assert!(
        overhead_p50 < 50.0,
        "bridge overhead p50 {overhead_p50:.2} us exceeded 50 us workstation budget"
    );
}
