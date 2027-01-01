//! Timed readiness checks. No task, RPC or database work is included.

use rustflow_core::DagScheduler;
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let n = args.next().map_or(100_000, |v| v.parse::<usize>().unwrap());
    let samples = args.next().map_or(5, |v| v.parse::<usize>().unwrap());
    assert!(n > 1 && samples > 0 && args.next().is_none());

    // Construct the source separately so validation and dispatch have distinct timings.
    let parents: Vec<Vec<usize>> = (0..n)
        .map(|i| i.checked_sub(1).into_iter().collect())
        .collect();
    println!("shape,nodes,edges,sample,plan_ms,execute_ms");
    for sample in 1..=samples {
        let start = Instant::now();
        let mut graph = DagScheduler::new(&parents).unwrap();
        let built = Instant::now();
        for i in 0..n {
            assert_eq!(graph.take_ready(), Some(i));
            graph.finish(i).unwrap();
        }
        assert!(graph.is_complete());
        println!(
            "chain,{n},{},{sample},{:.3},{:.3}",
            n - 1,
            (built - start).as_secs_f64() * 1e3,
            built.elapsed().as_secs_f64() * 1e3
        );
    }
    drop(parents);
    for sample in 1..=samples {
        let start = Instant::now();
        let mut graph = DagScheduler::new(&[vec![]]).unwrap();
        assert_eq!(graph.take_ready(), Some(0));
        let leaves: Vec<_> = (1..=n).map(|_| graph.push(&[0]).unwrap()).collect();
        let sink = graph.push(&leaves).unwrap();
        let built = Instant::now();
        graph.finish(0).unwrap();
        for i in leaves {
            assert_eq!(graph.take_ready(), Some(i));
            graph.finish(i).unwrap();
        }
        assert_eq!(graph.take_ready(), Some(sink));
        graph.finish(sink).unwrap();
        assert!(graph.is_complete());
        println!(
            "fan,{},{},{sample},{:.3},{:.3}",
            n + 2,
            2 * n,
            (built - start).as_secs_f64() * 1e3,
            built.elapsed().as_secs_f64() * 1e3
        );
    }
}
