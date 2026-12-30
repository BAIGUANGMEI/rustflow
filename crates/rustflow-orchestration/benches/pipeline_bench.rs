use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use rustflow_core::{RunKind, RunState, StateType, now_utc};
use rustflow_orchestration::{LeaseCheckResult, RetryPolicy, RulePipeline, TransitionContext};
use uuid::Uuid;

fn bench_pipeline(c: &mut Criterion) {
    let pipeline = RulePipeline::default_pipeline();
    let now = now_utc();
    let run_id = Uuid::now_v7();
    let retry_policy = RetryPolicy::new(3, 500, 10_000);

    c.bench_function("pipeline/accept_pending_to_running", |b| {
        b.iter(|| {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                run_id,
                StateType::Pending,
                RunState::running(),
                now,
            );
            black_box(pipeline.evaluate(&mut ctx))
        });
    });

    c.bench_function("pipeline/cache_hit_short_circuit", |b| {
        b.iter(|| {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                run_id,
                StateType::Pending,
                RunState::running(),
                now,
            );
            ctx.cached_result_ref = Some("s3://cache/key".to_string());
            black_box(pipeline.evaluate(&mut ctx))
        });
    });

    c.bench_function("pipeline/retry_policy_reject", |b| {
        b.iter(|| {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                run_id,
                StateType::Running,
                RunState::failed("transient"),
                now,
            );
            ctx.attempt = 1;
            ctx.retry_policy = Some(retry_policy);
            black_box(pipeline.evaluate(&mut ctx))
        });
    });

    c.bench_function("pipeline/parent_cancelled_abort", |b| {
        b.iter(|| {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                run_id,
                StateType::Pending,
                RunState::running(),
                now,
            );
            ctx.parent_flow_state = Some(StateType::Cancelling);
            black_box(pipeline.evaluate(&mut ctx))
        });
    });

    c.bench_function("pipeline/concurrency_gate_exhausted", |b| {
        b.iter(|| {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                run_id,
                StateType::Pending,
                RunState::running(),
                now,
            );
            ctx.lease_check = LeaseCheckResult::Exhausted {
                retry_after_ms: 100,
                active_slots: 4,
                max_slots: 4,
            };
            black_box(pipeline.evaluate(&mut ctx))
        });
    });
}

criterion_group!(benches, bench_pipeline);
criterion_main!(benches);
