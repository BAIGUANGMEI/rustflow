//! Immutable prefix trie in the storage order of enabled rules.
use rustflow_core::{ActionSpec, Automation, TriggerSpec};
use std::collections::HashMap;

pub(crate) struct Rule {
    pub auto: Automation,
    pub trigger: TriggerSpec,
    pub actions: Vec<ActionSpec>,
}

#[derive(Default)]
struct Node {
    children: HashMap<u8, usize>,
    rules: Vec<usize>,
}

pub(crate) struct RuleIndex {
    rules: Vec<Rule>,
    nodes: Vec<Node>,
}

impl RuleIndex {
    pub(crate) fn build(automations: Vec<Automation>) -> Self {
        let mut index = Self {
            rules: Vec::with_capacity(automations.len()),
            nodes: vec![Node::default()],
        };
        for auto in automations {
            let Ok(trigger) = serde_json::from_value::<TriggerSpec>(auto.trigger_spec.clone())
            else {
                tracing::warn!(automation_id=%auto.id,"skipping invalid automation trigger");
                continue;
            };
            let Ok(actions) = serde_json::from_value::<Vec<ActionSpec>>(auto.actions_spec.clone())
            else {
                tracing::warn!(automation_id=%auto.id,"skipping invalid automation actions");
                continue;
            };
            match &trigger {
                TriggerSpec::Reactive {
                    event_name_prefix, ..
                } => index.insert(event_name_prefix),
                TriggerSpec::Proactive {
                    after_event_prefix,
                    expect_event_prefix,
                    ..
                } => {
                    index.insert(after_event_prefix);
                    index.insert(expect_event_prefix);
                }
            }
            index.rules.push(Rule {
                auto,
                trigger,
                actions,
            });
        }
        index
    }

    fn insert(&mut self, prefix: &str) {
        let mut node = 0;
        if prefix != "*" {
            for byte in prefix.bytes() {
                node = if let Some(&next) = self.nodes[node].children.get(&byte) {
                    next
                } else {
                    let next = self.nodes.len();
                    self.nodes.push(Node::default());
                    self.nodes[node].children.insert(byte, next);
                    next
                };
            }
        }
        self.nodes[node].rules.push(self.rules.len());
    }

    pub(crate) fn matching(&self, name: &str) -> impl Iterator<Item = &Rule> {
        let mut hits = self.nodes[0].rules.clone();
        let mut node = 0;
        for byte in name.bytes() {
            let Some(&next) = self.nodes[node].children.get(&byte) else {
                break;
            };
            node = next;
            hits.extend_from_slice(&self.nodes[node].rules);
        }
        // Prefix length does not determine execution order. A proactive rule
        // whose two prefixes both match must still be evaluated only once.
        hits.sort_unstable();
        hits.dedup();
        hits.into_iter().map(|idx| &self.rules[idx])
    }
}
