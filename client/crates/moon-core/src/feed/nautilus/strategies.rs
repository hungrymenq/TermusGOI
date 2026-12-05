use std::collections::HashMap;

use anyhow::{Context, ensure};
use serde_json::{Map, Value};

use super::*;
use crate::feed::{SchemaField, SchemaFieldUi, SchemaKind, SchemaSection, StrategySchemaModel};

use nautilus_moon_proto::EMA_STRATEGY_ID as EMA;
// Сохраняем прежние ключи истории для двух ранее поставлявшихся стратегий.
fn row_id(id: &str) -> u64 {
    match id {
        EMA => 1,
        "MANUAL-001" => 2,
        _ => crate::util::fnv1a64(id.as_bytes()) | (1 << 63),
    }
}

fn schema_fields(schema: &Value) -> Vec<SchemaField> {
    schema["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(name, property)| {
            let (type_name, ui) = match property["type"].as_str()? {
                "integer" if property["format"] == "uint32" => ("UInt32", SchemaFieldUi::Edit),
                "integer" => ("Int64", SchemaFieldUi::Edit),
                "number" => ("Double", SchemaFieldUi::Edit),
                "string" => ("String", SchemaFieldUi::Edit),
                "boolean" => ("Bool", SchemaFieldUi::Checkbox),
                _ => return None,
            };
            Some(SchemaField {
                name: name.clone(),
                type_name: type_name.into(),
                ui,
                picklist: vec![],
                default: None,
            })
        })
        .collect()
}

fn typed_value(field: &SchemaField, text: &str) -> Option<Value> {
    let trimmed = text.trim();
    match field.type_name.as_str() {
        "String" => Some(Value::String(text.into())),
        "UInt32" => trimmed.parse::<u32>().ok().map(Value::from),
        "Int64" => trimmed.parse::<i64>().ok().map(Value::from),
        "Double" => trimmed
            .replace(',', ".")
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number),
        "Bool" => match trimmed.to_ascii_lowercase().as_str() {
            "yes" | "true" => Some(Value::Bool(true)),
            "no" | "false" => Some(Value::Bool(false)),
            _ => None,
        },
        _ => None,
    }
}

pub(super) struct Strategies<'a> {
    tx: &'a FeedTx,
    rows: Vec<StrategyRow>,
    fields: Vec<SchemaField>,
    selected: Option<bool>,
    pending: HashMap<u64, String>,
}

impl<'a> Strategies<'a> {
    pub fn new(tx: &'a FeedTx) -> Self {
        Self {
            tx,
            rows: vec![],
            fields: vec![],
            selected: None,
            pending: HashMap::new(),
        }
    }

    pub fn snapshot(&mut self, schemas: Vec<StrategySchemaMeta>) {
        self.rows.clear();
        self.fields.clear();
        let mut model = StrategySchemaModel::default();
        for s in schemas {
            let mut row = map_strategy_row(row_id(&s.strategy_id), &s);
            if s.strategy_id == EMA {
                let schema: Value = serde_json::from_str(&s.json_schema).unwrap_or_default();
                if schema[nautilus_moon_proto::RUNTIME_SCHEMA_KEY] == true {
                    self.fields = schema_fields(&schema);
                    row.kind_ordinal = 1;
                    row.checked = *self.selected.get_or_insert(s.running);
                    let status = if s.running {
                        "работает"
                    } else {
                        "остановлена"
                    };
                    model.kinds.push(SchemaKind {
                        ordinal: row.kind_ordinal,
                        name: row.kind.clone(),
                        sections: vec![SchemaSection {
                            title: format!("EMA по сделкам · {status}"),
                            fields: self.fields.clone(),
                        }],
                    });
                    let _ = self.tx.send(FeedMsg::StrategiesRunning(s.running));
                }
            }
            self.rows.push(row);
        }
        let _ = self.tx.send(FeedMsg::StrategySchema(model));
        let _ = self.tx.send(FeedMsg::Strategies(self.rows.clone()));
    }

    fn patch(&self, id: u64, edits: Vec<(String, String)>) -> anyhow::Result<String> {
        ensure!(
            id == row_id(EMA) && !self.fields.is_empty(),
            "Редактор этой стратегии недоступен"
        );
        let mut patch = Map::new();
        for (name, text) in edits {
            let field = self
                .fields
                .iter()
                .find(|f| f.name == name)
                .with_context(|| format!("Параметр {name} отсутствует в схеме ядра"))?;
            let value = typed_value(field, &text)
                .with_context(|| format!("Проверьте тип параметра {name}"))?;
            patch.insert(name, value);
        }
        Ok(Value::Object(patch).to_string())
    }

    fn feedback(&self, label: String, success: bool, error_msg: String) {
        let result = if success {
            Ok(label)
        } else {
            Err(format!("{label}: {error_msg}"))
        };
        let _ = self.tx.send(FeedMsg::NautilusStrategyResult {
            id: row_id(EMA),
            result,
        });
    }

    pub fn ack(&mut self, seq: u64, accepted: bool, message: String) {
        if let Some(label) = self.pending.remove(&seq) {
            if accepted {
                self.feedback(message, true, String::new());
            } else {
                self.feedback(label, false, message);
            }
        }
    }

    pub async fn dispatch(
        &mut self,
        cmd: CoreCmd,
        seq: u64,
        send: &mut quinn::SendStream,
    ) -> anyhow::Result<()> {
        let (label, command) = match cmd {
            CoreCmd::EditStrategyFields { edits, .. } => {
                // Мост предоставляет один исполняемый редактор. Не применяем часть смешанного выбора.
                let label = format!("Параметры {EMA}");
                let mut edits = edits.into_iter();
                let Some((id, fields)) = edits.next() else {
                    return Ok(());
                };
                if edits.next().is_some() {
                    self.feedback(label, false, "Выберите одну исполняемую стратегию".into());
                    return Ok(());
                }
                let patch = match self.patch(id, fields) {
                    Ok(patch) => patch,
                    Err(e) => {
                        self.feedback(label, false, e.to_string());
                        return Ok(());
                    }
                };
                (
                    label,
                    ManualTradingCommand::UpdateStrategyConfig {
                        cmd_seq: seq,
                        strategy_id: EMA.into(),
                        json_patch: patch,
                    },
                )
            }
            CoreCmd::StrategiesAction { checks, start_stop } => {
                if self.fields.is_empty() {
                    return Ok(());
                }
                if let Some((_, checked)) = checks.iter().find(|(id, _)| *id == row_id(EMA)) {
                    self.selected = Some(*checked);
                    if let Some(row) = self.rows.iter_mut().find(|r| r.id == row_id(EMA)) {
                        row.checked = *checked;
                    }
                    let _ = self.tx.send(FeedMsg::Strategies(self.rows.clone()));
                }
                let Some(running) = start_stop else {
                    return Ok(());
                };
                if self.selected != Some(true) {
                    return Ok(());
                }
                (
                    format!("Управление {EMA}"),
                    ManualTradingCommand::SetStrategyRunning {
                        cmd_seq: seq,
                        strategy_id: EMA.into(),
                        running,
                    },
                )
            }
            _ => unreachable!(),
        };
        self.pending.insert(seq, label);
        write_client_msg(send, &BridgeClientMsg::Command(command)).await
    }
}

impl Drop for Strategies<'_> {
    fn drop(&mut self) {
        for label in self.pending.values() {
            self.feedback(
                label.clone(),
                false,
                "Связь прервана до подтверждения ядра".into(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ema_snapshot() -> StrategySchemaMeta {
        StrategySchemaMeta {
            strategy_id: EMA.into(),
            kind: "EmaCross".into(),
            running: false,
            json_schema: json!({"x-nautilus-runtime":true,"properties":{
                "fast":{"type":"integer","format":"uint32"}, "size":{"type":"number"},
                "instrument":{"type":"string"}, "flag":{"type":"boolean"}
            }})
            .to_string(),
            current_values_json: json!({"fast":10,"size":0.01,"instrument":"BTC","flag":true})
                .to_string(),
        }
    }

    #[test]
    fn schema_drives_editor_and_typed_patch_by_stable_id() {
        let (tx, handle, _) = crate::feed::order_gate_test_feed();
        let mut editor = Strategies::new(&tx);
        let ema = ema_snapshot();
        let mut other = ema.clone();
        other.strategy_id = "MANUAL-001".into();
        for rows in [vec![ema.clone(), other.clone()], vec![other, ema]] {
            editor.snapshot(rows);
            let row = editor.rows.iter().find(|row| row.name == EMA).unwrap();
            assert_eq!(row.id, 1);
            assert!(row.fields.contains(&("instrument".into(), "BTC".into())));
            let changes = [
                ("fast", "2"),
                ("size", "0,03"),
                ("flag", "No"),
                ("instrument", "ETH"),
            ];
            let patch = editor
                .patch(row.id, changes.map(|(k, v)| (k.into(), v.into())).into())
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&patch).unwrap(),
                json!({"fast":2,"size":0.03,"flag":false,"instrument":"ETH"})
            );
            for (name, value) in [
                ("fast", "1.5"),
                ("fast", "-2"),
                ("size", "NaN"),
                ("other", "1"),
            ] {
                assert!(
                    editor
                        .patch(row.id, vec![(name.into(), value.into())])
                        .is_err()
                );
            }
        }
        let messages: Vec<_> = std::iter::from_fn(|| handle.rx.try_recv().ok()).collect();
        assert!(messages.iter().any(|msg| matches!(msg, FeedMsg::StrategySchema(model)
            if model.kinds[0].sections[0].fields.iter().any(|f| f.name == "flag" && f.ui == SchemaFieldUi::Checkbox))));
    }

    #[test]
    fn only_correlated_kernel_reply_confirms_an_edit() {
        let (tx, handle, _) = crate::feed::order_gate_test_feed();
        let mut editor = Strategies::new(&tx);
        editor.pending.insert(17, EMA.into());
        editor.ack(16, true, "Чужая команда".into());
        assert!(handle.rx.try_recv().is_err());
        editor.ack(17, false, "Неверный период".into());
        assert!(
            matches!(handle.rx.try_recv(), Ok(FeedMsg::NautilusStrategyResult { result: Err(reason), .. })
            if reason.contains("Неверный период"))
        );
        editor.ack(17, true, "Повтор".into());
        assert!(handle.rx.try_recv().is_err());
        editor.pending.insert(18, EMA.into());
        editor.ack(18, true, "Применено ядром".into());
        assert!(
            matches!(handle.rx.try_recv(), Ok(FeedMsg::NautilusStrategyResult { result: Ok(label), .. })
            if label == "Применено ядром")
        );
    }
}
