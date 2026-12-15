use std::sync::{Arc, RwLock};
use std::time::Duration;

use opentelemetry::metrics::Meter;
use opentelemetry::{KeyValue, global};
use opentelemetry_semantic_conventions::attribute::CPU_LOGICAL_NUMBER;
use opentelemetry_semantic_conventions::metric::{
	SYSTEM_CPU_LOGICAL_COUNT,
	SYSTEM_CPU_PHYSICAL_COUNT,
	SYSTEM_CPU_UTILIZATION,
	SYSTEM_MEMORY_LIMIT,
	SYSTEM_MEMORY_USAGE,
	SYSTEM_MEMORY_UTILIZATION,
};
use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};

const TARGET: &str = crate::build_target!("metrics", "host");

const UPDATE_INTERVAL: Duration = Duration::from_secs(5);

/// The latest sampled values of the host metrics that change over time
#[derive(Clone, Debug, Default)]
struct HostSnapshot {
	/// Utilisation per logical core, in `[0, 1]`
	per_core_cpu_util: Vec<f64>,
	/// Memory utilisation, in `[0, 1]`
	memory_util:       f64,
	memory_usage:      i64,
}

pub struct HostMetricsService;

impl HostMetricsService {
	/// Start collecting host metrics and set up meters to track them
	///
	/// # Panics
	/// Panics if getting the system info fails or if not called from within a
	/// tokio runtime
	pub fn start() {
		let mut system = System::new_with_specifics(
			RefreshKind::nothing()
				.with_cpu(CpuRefreshKind::nothing().with_usage())
				.with_memory(MemoryRefreshKind::nothing().with_ram()),
		)
		.expect("failed to get system info");

		let meter = global::meter("blokmap.core.metrics.host");

		Self::record_constants(&meter, &system);

		let snapshot = Arc::new(RwLock::new(HostSnapshot::default()));
		Self::update_snapshot(&mut system, &snapshot);
		Self::build_observers(&meter, &snapshot);

		tokio::spawn(Self::update_worker(system, snapshot));
	}

	/// Record the host metrics that do not change while the process runs
	#[allow(clippy::cast_possible_wrap)]
	fn record_constants(meter: &Meter, system: &System) {
		let logical_cores = system.cpus().len() as i64;
		let memory_total = system.total_memory().cast_signed();

		match System::physical_core_count() {
			Ok(physical_cores) => {
				meter
					.i64_up_down_counter(SYSTEM_CPU_PHYSICAL_COUNT)
					.with_description("Physical CPU cores")
					.with_unit("{cpu}")
					.build()
					.add(physical_cores as i64, &[]);
			},
			Err(e) => {
				warn!(
					target: TARGET,
					error = %e,
					"failed to get physical CPU core count"
				);
			},
		}

		meter
			.i64_up_down_counter(SYSTEM_CPU_LOGICAL_COUNT)
			.with_description("Logical CPU cores")
			.with_unit("{cpu}")
			.build()
			.add(logical_cores, &[]);

		meter
			.i64_up_down_counter(SYSTEM_MEMORY_LIMIT)
			.with_description("Total memory available to the system")
			.with_unit("By")
			.build()
			.add(memory_total, &[]);
	}

	fn build_observers(meter: &Meter, snapshot: &Arc<RwLock<HostSnapshot>>) {
		let cpu_snapshot = Arc::clone(snapshot);
		meter
			.f64_observable_gauge(SYSTEM_CPU_UTILIZATION)
			.with_description("CPU utilisation per logical core")
			.with_unit("1")
			.with_callback(move |observer| {
				let Some(snapshot) = read(&cpu_snapshot) else { return };

				for (i, util) in snapshot.per_core_cpu_util.iter().enumerate() {
					#[allow(clippy::cast_possible_wrap)]
					observer.observe(
						*util,
						&[KeyValue::new(CPU_LOGICAL_NUMBER, i as i64)],
					);
				}
			})
			.build();

		let mem_util_snapshot = Arc::clone(snapshot);
		meter
			.f64_observable_gauge(SYSTEM_MEMORY_UTILIZATION)
			.with_description("Global memory utilisation")
			.with_unit("1")
			.with_callback(move |observer| {
				if let Some(snapshot) = read(&mem_util_snapshot) {
					observer.observe(snapshot.memory_util, &[]);
				}
			})
			.build();

		let mem_usage_snapshot = Arc::clone(snapshot);
		meter
			.i64_observable_up_down_counter(SYSTEM_MEMORY_USAGE)
			.with_description("Global memory usage")
			.with_unit("By")
			.with_callback(move |observer| {
				if let Some(snapshot) = read(&mem_usage_snapshot) {
					observer.observe(snapshot.memory_usage, &[]);
				}
			})
			.build();
	}

	async fn update_worker(
		mut system: System,
		snapshot: Arc<RwLock<HostSnapshot>>,
	) {
		let mut tick = tokio::time::interval(UPDATE_INTERVAL);

		loop {
			tick.tick().await;
			Self::update_snapshot(&mut system, &snapshot);
		}
	}

	fn update_snapshot(system: &mut System, snapshot: &RwLock<HostSnapshot>) {
		system.refresh_cpu_usage();
		system
			.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());

		let memory_total = system.total_memory();
		let memory_usage = system.used_memory();
		#[allow(clippy::cast_precision_loss)]
		let memory_util = if memory_total == 0 {
			0.
		} else {
			memory_usage as f64 / memory_total as f64
		};

		let mut snapshot = match snapshot.write() {
			Ok(lock) => lock,
			Err(e) => {
				error!(
					target: TARGET,
					error = %e,
					"failed to lock host metrics"
				);
				return;
			},
		};

		// Reuse the existing allocation
		snapshot.per_core_cpu_util.clear();
		snapshot.per_core_cpu_util.extend(
			system.cpus().iter().map(|cpu| f64::from(cpu.usage()) / 100.),
		);
		snapshot.memory_util = memory_util;
		snapshot.memory_usage = memory_usage.cast_signed();
	}
}

fn read(
	snapshot: &RwLock<HostSnapshot>,
) -> Option<std::sync::RwLockReadGuard<'_, HostSnapshot>> {
	match snapshot.read() {
		Ok(lock) => Some(lock),
		Err(e) => {
			error!(target: TARGET, error = %e, "failed to lock host metrics");
			None
		},
	}
}
