use std::fmt;

use super::RuleExplanation;

impl fmt::Display for RuleExplanation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Rule: {}", self.name)?;

        // Pattern origin (if rule was expanded from a pattern)
        if let Some((ref pat_name, ref args)) = self.pattern_origin {
            writeln!(f, "  Pattern: {}({})", pat_name, args.join(", "))?;
        }

        // Bindings
        writeln!(f, "  Bindings:")?;
        for b in &self.bindings {
            match &b.filter {
                Some(filter) => {
                    writeln!(f, "    {} -> {}  [filter: {}]", b.alias, b.window, filter)?
                }
                None => writeln!(f, "    {} -> {}", b.alias, b.window)?,
            }
        }

        // Match
        writeln!(
            f,
            "  Match <{}> {}:",
            self.match_expl.keys, self.match_expl.window_spec
        )?;
        // Seq-mode rules drive progression through `event_steps` too, so the steps
        // appear twice unless we suppress the `on event:` section for them.
        if self.match_expl.seq.is_none() && !self.match_expl.event_steps.is_empty() {
            if self.match_expl.accu {
                writeln!(f, "    on event<accu>:")?;
            } else {
                writeln!(f, "    on event:")?;
            }
            for (i, step) in self.match_expl.event_steps.iter().enumerate() {
                writeln!(f, "      step {}: {}", i + 1, step)?;
            }
        }
        if !self.match_expl.close_steps.is_empty() {
            let label = match self.match_expl.close_mode {
                Some(crate::ast::CloseMode::And) => "and close:",
                _ => "on close:",
            };
            writeln!(f, "    {}", label)?;
            for (i, step) in self.match_expl.close_steps.iter().enumerate() {
                writeln!(f, "      step {}: {}", i + 1, step)?;
            }
        }
        if let Some(chain_steps) = &self.match_expl.seq {
            writeln!(f, "    seq:")?;
            for (i, step) in chain_steps.iter().enumerate() {
                writeln!(f, "      step {}: {}", i + 1, step)?;
            }
        }
        if let Some(ref resolve) = self.match_expl.resolve {
            writeln!(
                f,
                "    resolve: after {} ({}) emit {}",
                resolve.after, resolve.clock, resolve.emit
            )?;
            if let Some(pct) = resolve.hysteresis_percent {
                writeln!(f, "      hysteresis {}%", pct)?;
                // 动态阈值场景：展开后的恢复线是 `runtime(...) * 0.9`。不显示的话
                // explain 里完全看不出恢复线来自外部服务（warp-fusion#144 点 3）。
                if resolve.steps.iter().any(|s| s.contains("runtime(")) {
                    writeln!(f, "      expanded recovery line:")?;
                    for (i, step) in resolve.steps.iter().enumerate() {
                        writeln!(f, "        step {}: {}", i + 1, step)?;
                    }
                }
            } else if !resolve.steps.is_empty() {
                writeln!(f, "      recovered when:")?;
                for (i, step) in resolve.steps.iter().enumerate() {
                    writeln!(f, "        step {}: {}", i + 1, step)?;
                }
            }
        }
        if !self.match_expl.severities.is_empty() {
            let width = self
                .match_expl
                .severities
                .iter()
                .map(|s| s.name.len())
                .max()
                .unwrap_or(0);
            writeln!(f, "    severity:")?;
            for sev in &self.match_expl.severities {
                writeln!(
                    f,
                    "      {:width$} (level {}) when {} {} {}",
                    sev.name,
                    sev.level,
                    sev.label,
                    sev.cmp,
                    sev.threshold,
                    width = width
                )?;
            }
        }

        // Score
        writeln!(f, "  Score: {}", self.score)?;

        // Joins
        if !self.joins.is_empty() {
            writeln!(f, "  Joins:")?;
            for j in &self.joins {
                writeln!(f, "    {}", j)?;
            }
        }

        // Entity
        writeln!(f, "  Entity: {} = {}", self.entity_type, self.entity_id)?;

        // Yield
        writeln!(f, "  Yield -> {}:", self.yield_target)?;
        for (name, value) in &self.yield_fields {
            writeln!(
                f,
                "    {:width$} = {}",
                name,
                value,
                width = max_field_width(&self.yield_fields)
            )?;
        }

        // Conv
        if let Some(ref chains) = self.conv {
            writeln!(f, "  Conv:")?;
            for chain in chains {
                writeln!(f, "    {}", chain)?;
            }
        }

        // Lineage
        if !self.lineage.is_empty() {
            writeln!(f, "  Field Lineage:")?;
            for (name, origin) in &self.lineage {
                writeln!(
                    f,
                    "    {:width$} <- {}",
                    name,
                    origin,
                    width = max_field_width(&self.lineage)
                )?;
            }
        }

        // Limits
        if let Some(ref limits) = self.limits {
            writeln!(f, "  Limits: {}", limits)?;
        }

        Ok(())
    }
}

fn max_field_width(fields: &[(String, String)]) -> usize {
    fields.iter().map(|(n, _)| n.len()).max().unwrap_or(0)
}
