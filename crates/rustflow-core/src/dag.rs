//! Readiness for a runtime DAG. Only the driver that observed a successful
//! result may release outgoing edges. No threads are reserved for blocked work.

use crate::{Result, RustflowError};
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Waiting,
    Running,
    Done,
}

/// Node IDs are zero-based insertion indices. Duplicate parents count once.
#[derive(Debug)]
pub struct DagScheduler {
    outgoing: Vec<Vec<usize>>,
    remaining: Vec<usize>,
    phases: Vec<Phase>,
    ready: VecDeque<usize>,
    unfinished: usize,
}

impl DagScheduler {
    /// Validate an entire batch (including forward references) before dispatch.
    pub fn new(parents: &[Vec<usize>]) -> Result<Self> {
        let n = parents.len();
        let mut outgoing = vec![Vec::new(); n];
        let mut remaining = vec![0; n];
        let mut ready = VecDeque::new();
        for (child, edges) in parents.iter().enumerate() {
            for &parent in edges {
                let targets = outgoing.get_mut(parent).ok_or_else(|| {
                    RustflowError::InvalidInput(format!("unknown parent {parent} for node {child}"))
                })?;
                // All edges for this child arrive together.
                if targets.last() != Some(&child) {
                    targets.push(child);
                    remaining[child] += 1;
                }
            }
            if remaining[child] == 0 {
                ready.push_back(child);
            }
        }
        let mut queue = ready.clone();
        let mut pending = remaining.clone();
        while let Some(parent) = queue.pop_front() {
            for &child in &outgoing[parent] {
                pending[child] -= 1;
                if pending[child] == 0 {
                    queue.push_back(child);
                }
            }
        }
        if let Some(node) = pending.iter().position(|&count| count > 0) {
            return Err(RustflowError::InvalidInput(format!(
                "cycle blocks DAG node {node}"
            )));
        }
        Ok(Self {
            outgoing,
            remaining,
            phases: vec![Phase::Waiting; n],
            ready,
            unfinished: n,
        })
    }

    /// Extend an active graph using only already defined parents.
    pub fn push(&mut self, parents: &[usize]) -> Result<usize> {
        let child = self.phases.len();
        if parents.iter().any(|&parent| parent >= child) {
            return Err(RustflowError::InvalidInput(
                "unknown parent in DAG extension".into(),
            ));
        }
        let mut count = 0;
        for &parent in parents {
            if self.phases[parent] != Phase::Done && self.outgoing[parent].last() != Some(&child) {
                self.outgoing[parent].push(child);
                count += 1;
            }
        }
        self.phases.push(Phase::Waiting);
        self.outgoing.push(Vec::new());
        self.remaining.push(count);
        self.unfinished += 1;
        if count == 0 {
            self.ready.push_back(child);
        }
        Ok(child)
    }

    /// Claim a ready node. None may also mean parents are still running.
    pub fn take_ready(&mut self) -> Option<usize> {
        let node = self.ready.pop_front()?;
        self.phases[node] = Phase::Running;
        Some(node)
    }

    /// Release children once, after the result is available.
    pub fn finish(&mut self, node: usize) -> Result<()> {
        if self.phases.get(node) != Some(&Phase::Running) {
            return Err(RustflowError::InvalidInput(format!(
                "DAG node {node} is not running"
            )));
        }
        self.phases[node] = Phase::Done;
        self.unfinished -= 1;
        for child in std::mem::take(&mut self.outgoing[node]) {
            self.remaining[child] -= 1;
            if self.remaining[child] == 0 {
                self.ready.push_back(child);
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.unfinished == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_chain_and_dynamic_fan_in_release_completed_edges() {
        let n = 100_000;
        let mut edges = vec![vec![]];
        edges.extend((0..n).map(|i| vec![i]));
        let mut dag = DagScheduler::new(&edges).unwrap();
        for i in 0..n {
            assert_eq!(dag.take_ready(), Some(i));
            dag.finish(i).unwrap();
        }
        assert_eq!(dag.take_ready(), Some(n));
        let children: Vec<_> = (0..n).map(|_| dag.push(&[n, 0]).unwrap()).collect();
        let sink = dag.push(&children).unwrap();
        dag.finish(n).unwrap();
        assert_eq!(dag.outgoing[n].capacity(), 0);
        for id in &children {
            assert_eq!(dag.take_ready(), Some(*id));
        }
        for id in children.into_iter().rev() {
            assert_eq!(dag.take_ready(), None);
            dag.finish(id).unwrap();
        }
        assert_eq!(dag.take_ready(), Some(sink));
        dag.finish(sink).unwrap();
        assert!(dag.is_complete());
    }

    #[test]
    fn validates_before_admission() {
        assert!(DagScheduler::new(&[vec![], vec![2], vec![1]]).is_err());
        assert!(DagScheduler::new(&[vec![0]]).is_err());
        assert!(DagScheduler::new(&[vec![1]]).is_err());
        assert!(DagScheduler::new(&[]).unwrap().is_complete());
    }

    #[test]
    fn out_of_order_fan_in_and_runtime_growth() {
        let mut dag = DagScheduler::new(&[vec![1, 2, 1], vec![], vec![]]).unwrap();
        assert!(dag.finish(0).is_err());
        assert_eq!(dag.take_ready(), Some(1));
        assert_eq!(dag.take_ready(), Some(2));
        dag.finish(2).unwrap();
        assert!(dag.finish(2).is_err());
        assert!(dag.push(&[1, 9]).is_err());
        assert_eq!(dag.push(&[1, 2, 1]).unwrap(), 3);
        assert_eq!(dag.take_ready(), None);
        dag.finish(1).unwrap();
        assert_eq!(dag.take_ready(), Some(0));
        assert_eq!(dag.take_ready(), Some(3));
        dag.finish(3).unwrap();
        dag.finish(0).unwrap();
        assert!(dag.is_complete());
        assert_eq!(dag.push(&[0, 3]).unwrap(), 4);
        assert_eq!(dag.take_ready(), Some(4));
        assert!(!dag.is_complete());
    }
}
