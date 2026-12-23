use rdf_fusion_common::Numeric;

/// Represents the state of a numeric aggregation for a single group.
#[derive(Debug, Clone, Copy)]
pub struct NumericState {
    pub is_error: bool,
    pub value: Numeric,
}

impl NumericState {
    /// Creates a new [`NumericState`] with the given value.
    pub fn new_untouched_integer(value: i64) -> Self {
        NumericState {
            is_error: false,
            value: Numeric::Integer(value.into()),
        }
    }

    /// Creates a new [`NumericState`] that represents an error.
    pub fn error() -> Self {
        NumericState {
            is_error: true,
            value: Numeric::Int(0.into()),
        }
    }

    /// Adds the given value to the sum.
    pub fn acc_sum_single(&mut self, numeric: Numeric) {
        if self.is_error {
            return;
        }

        let result = self.value.checked_add(numeric);
        match result {
            Ok(new_result) => {
                self.value = new_result;
            }
            Err(_) => {
                self.is_error = true;
            }
        }
    }
}
