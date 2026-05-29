use crate::Value;

#[derive(Clone, Debug, Default)]
pub(crate) struct Row(Vec<(String, Value)>);

impl Row {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn line(line: String) -> Self {
        Self(vec![("line".to_string(), Value::Utf8(line))])
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Value> {
        self.0
            .iter()
            .find_map(|(field, value)| (field == name).then_some(value))
    }

    pub(crate) fn insert(&mut self, name: String, value: Value) {
        if let Some((_, existing)) = self.0.iter_mut().find(|(field, _)| field == &name) {
            *existing = value;
        } else {
            self.0.push((name, value));
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter().map(|(name, value)| (name, value))
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().map(|(_, value)| value)
    }
}
