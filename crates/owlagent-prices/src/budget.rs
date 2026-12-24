use owlagent_core::ProviderOrigin;

use crate::{CompileError, PriceKey};

// One allowance covers the work and allocations of an import, including fallback and the
// catalog it would publish. A band includes a tariff map; count it as multiple slots.
pub(crate) struct Budget(usize);

impl Budget {
    pub const BAND: usize = 16;
    const LIMIT: usize = 512 * 1024;
    const MAX_LABEL_BYTES: usize = 512;

    pub fn charge(&mut self, count: usize, units: usize) -> Result<(), CompileError> {
        self.0 = count
            .checked_mul(units)
            .and_then(|cost| self.0.checked_sub(cost))
            .ok_or(CompileError::ExpansionLimit)?;
        Ok(())
    }

    pub fn text_units(text: &str) -> usize {
        1 + text.len().div_ceil(16)
    }

    pub fn label(&mut self, text: &str) -> Result<(), CompileError> {
        if text.len() > Self::MAX_LABEL_BYTES {
            return Err(CompileError::ExpansionLimit);
        }
        self.charge(1, Self::text_units(text))
    }

    pub fn route_labels(route: &ProviderOrigin) -> impl Iterator<Item = &str> {
        [
            Some(route.adapter.as_str()),
            Some(route.api_family.as_str()),
            Some(route.endpoint_or_deployment.as_str()),
            route.account.as_deref(),
            route.model.as_deref(),
            route.session.as_deref(),
        ]
        .into_iter()
        .flatten()
    }

    pub fn key(&mut self, key: &PriceKey) -> Result<(), CompileError> {
        self.label(&key.provider)?;
        self.label(&key.model)
    }

    #[cfg(test)]
    pub fn with_limit(limit: usize) -> Self {
        Self(limit)
    }
}

impl Default for Budget {
    fn default() -> Self {
        Self(Self::LIMIT)
    }
}
