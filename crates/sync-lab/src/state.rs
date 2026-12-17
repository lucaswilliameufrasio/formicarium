use crate::trace::QueryKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Viewer {
    pub id: usize,
    pub group: &'static str,
}

pub const VIEWERS: [Viewer; 4] = [
    Viewer {
        id: 1,
        group: "alpha",
    },
    Viewer {
        id: 2,
        group: "alpha",
    },
    Viewer {
        id: 3,
        group: "beta",
    },
    Viewer {
        id: 4,
        group: "gamma",
    },
];

pub fn equivalent_groups() -> Vec<(&'static str, Vec<usize>)> {
    vec![("alpha", vec![1, 2]), ("beta", vec![3]), ("gamma", vec![4])]
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedState {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

impl ObservedState {
    pub fn new(columns: &[&str], rows: Vec<Vec<Option<String>>>) -> Self {
        Self {
            columns: columns.iter().map(|name| (*name).to_string()).collect(),
            rows,
        }
    }

    pub fn from_rows(columns: &[String], rows: Vec<Vec<Option<String>>>) -> Self {
        Self {
            columns: columns.to_vec(),
            rows,
        }
    }

    fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column == name)
    }

    pub fn group_values(&self) -> Vec<Option<String>> {
        let Some(index) = self.column_index("group_key") else {
            return Vec::new();
        };
        self.rows
            .iter()
            .map(|row| row.get(index).cloned().unwrap_or(None))
            .collect()
    }

    pub fn is_authorized_for(&self, group: &str) -> bool {
        let Some(index) = self.column_index("group_key") else {
            return false;
        };
        self.rows
            .iter()
            .all(|row| row.get(index).and_then(|value| value.as_deref()) == Some(group))
    }

    pub fn max_version(&self) -> Option<i64> {
        let index = self.column_index("version")?;
        self.rows
            .iter()
            .filter_map(|row| row.get(index).and_then(|v| v.as_deref()))
            .filter_map(|value| value.parse::<i64>().ok())
            .max()
            .or(Some(0))
    }

    pub fn canonical_text(&self) -> String {
        let mut out = String::new();
        out.push_str(&self.columns.join("|"));
        out.push('\n');
        for row in &self.rows {
            for (index, value) in row.iter().enumerate() {
                if index > 0 {
                    out.push('|');
                }
                match value {
                    Some(value) => out.push_str(value),
                    None => out.push_str("NULL"),
                }
            }
            out.push('\n');
        }
        out
    }
}

pub fn columns_for(kind: QueryKind) -> &'static [&'static str] {
    match kind {
        QueryKind::Simple => &["id", "group_key", "value", "version"],
        QueryKind::Complex => &["group_key", "label", "rows", "total", "version"],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_and_version_use_named_columns() {
        let state = ObservedState::new(
            &["id", "group_key", "value", "version"],
            vec![
                vec![
                    Some("1".into()),
                    Some("alpha".into()),
                    Some("10".into()),
                    Some("3".into()),
                ],
                vec![
                    Some("2".into()),
                    Some("alpha".into()),
                    Some("20".into()),
                    Some("5".into()),
                ],
            ],
        );
        assert!(state.is_authorized_for("alpha"));
        assert!(!state.is_authorized_for("beta"));
        assert_eq!(
            state.group_values(),
            vec![Some("alpha".into()), Some("alpha".into())]
        );
        assert_eq!(state.max_version(), Some(5));
        assert!(state.canonical_text().contains("2|alpha|20|5"));
    }

    #[test]
    fn equivalent_viewer_groups_are_explicit() {
        assert_eq!(equivalent_groups().len(), 3);
        assert_eq!(VIEWERS.iter().filter(|v| v.group == "alpha").count(), 2);
    }
}
