use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{AcpError, Client, valid_id};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ConfigValue {
    Select(String),
    Boolean(bool),
}

#[derive(Default)]
pub(super) struct Settings {
    standard: bool,
    options: Vec<Value>,
    context_reset: bool,
    model_update: u64,
    mode_update: u64,
    legacy_model: Option<String>,
    legacy_mode: Option<String>,
}

impl Settings {
    pub(super) fn setup(&mut self, result: &Value) -> Result<(), AcpError> {
        if !result["configOptions"].is_null() {
            self.replace(&mut result["configOptions"].clone())?;
        } else if !self.standard {
            let fallback = [
                legacy(
                    &result["modes"],
                    "mode",
                    "Mode",
                    "currentModeId",
                    "availableModes",
                    "id",
                )?,
                legacy(
                    &result["models"],
                    "model",
                    "Model",
                    "currentModelId",
                    "availableModels",
                    "modelId",
                )?,
            ];
            for mut option in fallback.into_iter().flatten() {
                let id = option["id"].as_str().expect("legacy option ID").to_owned();
                let observed = if id == "mode" {
                    &self.legacy_mode
                } else {
                    &self.legacy_model
                };
                if let Some(current) = observed {
                    option["currentValue"] = json!(current);
                }
                if let Some(existing) = self.option_mut(&id) {
                    *existing = option;
                } else {
                    self.options.push(option);
                }
            }
        }
        Ok(())
    }

    fn replace(&mut self, raw: &mut Value) -> Result<(), AcpError> {
        let options = raw.as_array_mut().ok_or(AcpError::Protocol)?;
        let mut seen = std::collections::BTreeSet::new();
        for option in options.iter_mut() {
            if option["type"] == "select" && option["currentValue"].is_null() {
                option["currentValue"] = json!("");
            }
            let id = option["id"]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or(AcpError::Protocol)?;
            if !seen.insert(id.to_owned()) || !option["type"].is_string() {
                return Err(AcpError::Protocol);
            }
        }
        self.options.clone_from(options);
        self.standard = true;
        Ok(())
    }

    fn option_mut(&mut self, id: &str) -> Option<&mut Value> {
        self.options.iter_mut().find(|option| option["id"] == id)
    }

    fn update_legacy(&mut self, id: &str, value: &str) {
        if !self.standard
            && let Some(option) = self.option_mut(id)
        {
            option["currentValue"] = json!(value);
        }
    }

    pub(super) fn update(&mut self, update: &mut Value) -> Result<(), AcpError> {
        match update["sessionUpdate"].as_str() {
            Some("config_option_update") => self.replace(&mut update["configOptions"]),
            Some("current_mode_update") => {
                if let Some(value) = update["currentModeId"].as_str().filter(|id| valid_id(id)) {
                    self.mode_update = self.mode_update.saturating_add(1);
                    self.legacy_mode = Some(value.to_owned());
                    self.update_legacy("mode", value);
                }
                Ok(())
            }
            Some("current_model_update") => {
                if let Some(value) = update["currentModelId"]
                    .as_str()
                    .or_else(|| update["modelId"].as_str())
                    .filter(|id| valid_id(id))
                {
                    self.model_update = self.model_update.saturating_add(1);
                    self.legacy_model = Some(value.to_owned());
                    self.update_legacy("model", value);
                }
                Ok(())
            }
            Some("compaction_update") if update["status"] == "completed" => {
                self.context_reset = true;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

fn legacy(
    raw: &Value,
    id: &str,
    label: &str,
    current: &str,
    available: &str,
    choice_id: &str,
) -> Result<Option<Value>, AcpError> {
    if raw.is_null() {
        return Ok(None);
    }
    let entries = raw[available].as_array().ok_or(AcpError::Protocol)?;
    let choices = entries
        .iter()
        .map(|choice| {
            let value = choice[choice_id]
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or(AcpError::Protocol)?;
            let name = choice["name"].as_str().unwrap_or(value);
            Ok(json!({"value":value,"name":name,"description":choice["description"]}))
        })
        .collect::<Result<Vec<_>, AcpError>>()?;
    Ok(Some(
        json!({"id":id,"name":label,"category":id,"type":"select","currentValue":raw[current].as_str().unwrap_or_default(),"options":choices}),
    ))
}

impl Client {
    /// Standard ACP options (including extension fields), or synthesized legacy selects.
    #[must_use]
    pub fn config_options(&self) -> &[Value] {
        &self.settings.options
    }

    /// Consume evidence that the associated peer completed compaction.
    pub fn take_context_reset(&mut self) -> bool {
        std::mem::take(&mut self.settings.context_reset)
    }

    /// Update one configuration option while the connection is idle.
    ///
    /// # Errors
    /// Rejects invalid selectors and peers that refuse the request. Retires an uncertain connection.
    pub async fn set_config_option(
        &mut self,
        option: &str,
        value: ConfigValue,
    ) -> Result<&[Value], AcpError> {
        if !valid_id(option) || matches!(&value, ConfigValue::Select(s) if !valid_id(s)) {
            return Err(AcpError::Setup);
        }
        if !self.settings.standard
            && self
                .config_options()
                .iter()
                .any(|item| item["id"] == option)
        {
            let ConfigValue::Select(value) = value else {
                return Err(AcpError::Setup);
            };
            match option {
                "mode" => self.set_mode(&value).await?,
                "model" => self.set_model(&value).await?,
                _ => return Err(AcpError::Unsupported),
            }
        } else {
            let result = self
                .idle_setting(
                    "session/set_config_option",
                    json!({"configId":option,"value":value}),
                )
                .await?;
            if let Err(error) = self.settings.replace(&mut result["configOptions"].clone()) {
                self.retired = true;
                return Err(error);
            }
        }
        Ok(self.config_options())
    }

    /// Send the legacy ACP mode-selection method.
    ///
    /// # Errors
    /// Rejects invalid input or a refused or uncertain peer operation.
    pub async fn set_mode(&mut self, mode: &str) -> Result<(), AcpError> {
        if !valid_id(mode) {
            return Err(AcpError::Setup);
        }
        let revision = self.settings.mode_update;
        self.idle_setting("session/set_mode", json!({"modeId":mode}))
            .await?;
        if revision == self.settings.mode_update {
            self.settings.update_legacy("mode", mode);
        }
        Ok(())
    }

    /// Send the legacy ACP model-selection method.
    ///
    /// # Errors
    /// Rejects invalid input or a refused or uncertain peer operation.
    pub async fn set_model(&mut self, model: &str) -> Result<(), AcpError> {
        if !valid_id(model) {
            return Err(AcpError::Setup);
        }
        let revision = self.settings.model_update;
        self.idle_setting("session/set_model", json!({"modelId":model}))
            .await?;
        if revision == self.settings.model_update {
            self.settings.update_legacy("model", model);
        }
        Ok(())
    }

    async fn idle_setting(&mut self, method: &str, mut params: Value) -> Result<Value, AcpError> {
        if self.retired {
            return Err(AcpError::Unknown);
        }
        params["sessionId"] = json!(self.association.as_ref().ok_or(AcpError::Setup)?.session_id);
        self.retired = true;
        let result = tokio::time::timeout(self.limits.setup, self.request(method, params))
            .await
            .map_err(|_| AcpError::Unknown)?;
        if matches!(result, Ok(_) | Err(AcpError::Refused(_))) {
            self.retired = false;
        }
        result
    }
}
