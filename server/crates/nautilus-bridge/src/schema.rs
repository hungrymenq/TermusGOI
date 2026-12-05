use std::collections::HashMap;

use nautilus_moon_proto::StrategySchemaMeta;
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ManualTerminalParams {
    pub default_order_usd: f64,
    pub post_only: bool,
    pub reduce_only: bool,
    pub default_sl_pct: f64,
    pub default_tp_pct: f64,
}

pub struct StrategyRegistry {
    strategies: HashMap<String, StrategyEntry>,
    pub ema: Option<crate::ema::EmaHandle>,
}

struct StrategyEntry {
    kind: String,
    running: bool,
    schema_json: String,
    values: serde_json::Value,
}

impl Default for StrategyRegistry {
    fn default() -> Self {
        let mut strategies = HashMap::new();

        let manual_schema = serde_json::to_string(&schema_for!(ManualTerminalParams))
            .unwrap_or_else(|_| "{}".to_string());
        let manual_vals = serde_json::to_value(ManualTerminalParams {
            default_order_usd: 250.0,
            post_only: false,
            reduce_only: false,
            default_sl_pct: 1.5,
            default_tp_pct: 3.0,
        })
        .unwrap_or_default();
        strategies.insert(
            "MANUAL-001".to_string(),
            StrategyEntry {
                kind: "ManualControl".to_string(),
                running: true,
                schema_json: manual_schema,
                values: manual_vals,
            },
        );

        Self {
            strategies,
            ema: None,
        }
    }
}

impl StrategyRegistry {
    pub fn snapshot(&self) -> Vec<StrategySchemaMeta> {
        let mut out: Vec<_> = self
            .strategies
            .iter()
            .map(|(id, e)| StrategySchemaMeta {
                strategy_id: id.clone(),
                kind: e.kind.clone(),
                running: e.running,
                json_schema: e.schema_json.clone(),
                current_values_json: e.values.to_string(),
            })
            .collect();
        if let Some(ema) = &self.ema {
            out.push(ema.borrow().snapshot());
        }
        out.sort_by(|a, b| a.strategy_id.cmp(&b.strategy_id));
        out
    }

    pub fn update_config(
        &mut self,
        strategy_id: &str,
        json_patch: &str,
        has_exposure: bool,
    ) -> anyhow::Result<()> {
        if strategy_id == crate::ema::ID {
            let ema = self
                .ema
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("EMA недоступна"))?;
            return ema.borrow_mut().update(json_patch, has_exposure);
        }
        let entry = self
            .strategies
            .get_mut(strategy_id)
            .ok_or_else(|| anyhow::anyhow!("unknown strategy_id: {strategy_id}"))?;
        let patch: serde_json::Value = serde_json::from_str(json_patch)?;
        let Some(patch_obj) = patch.as_object() else {
            anyhow::bail!("strategy json_patch must be a JSON object");
        };
        let Some(target_obj) = entry.values.as_object_mut() else {
            anyhow::bail!("internal strategy values corrupt");
        };
        for (k, v) in patch_obj {
            target_obj.insert(k.clone(), v.clone());
        }
        Ok(())
    }

    pub fn set_running(&mut self, strategy_id: &str, running: bool) -> anyhow::Result<()> {
        if strategy_id == crate::ema::ID {
            let ema = self
                .ema
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("EMA недоступна"))?;
            ema.borrow_mut().set_running(running);
            return Ok(());
        }
        let entry = self
            .strategies
            .get_mut(strategy_id)
            .ok_or_else(|| anyhow::anyhow!("unknown strategy_id: {strategy_id}"))?;
        entry.running = running;
        Ok(())
    }
}
