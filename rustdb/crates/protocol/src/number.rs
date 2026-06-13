use std::cmp::Ordering;

use crate::{ErrorKind, ProtocolError};

const MAX_PRECISION_DIGITS: usize = 38;
const MIN_ADJUSTED_EXPONENT: i64 = -130;
const MAX_ADJUSTED_EXPONENT: i64 = 125;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamoNumber {
    sign: i8,
    digits: String,
    adjusted_exponent: i64,
}

impl DynamoNumber {
    pub fn parse(value: &str) -> Result<Self, ProtocolError> {
        if value.is_empty() {
            return empty_number_error();
        }
        if value.trim() != value {
            return invalid_number_error(value);
        }

        let (negative, unsigned) = match value.strip_prefix('-') {
            Some(value) => (true, value),
            None => (false, value.strip_prefix('+').unwrap_or(value)),
        };
        if unsigned.is_empty() {
            return invalid_number_error(value);
        }

        let (mantissa, exponent) = split_exponent(unsigned, value)?;
        let (whole, fraction) = split_mantissa(mantissa, value)?;
        let raw_digits = format!("{whole}{fraction}");
        if raw_digits.is_empty() || !raw_digits.chars().all(|ch| ch.is_ascii_digit()) {
            return invalid_number_error(value);
        }

        let Some(first_non_zero) = raw_digits.find(|ch| ch != '0') else {
            return Ok(Self {
                sign: 0,
                digits: "0".to_string(),
                adjusted_exponent: 0,
            });
        };

        let decimal_pos = whole.len() as i64 + exponent;
        let adjusted_exponent = decimal_pos - first_non_zero as i64 - 1;
        if !(MIN_ADJUSTED_EXPONENT..=MAX_ADJUSTED_EXPONENT).contains(&adjusted_exponent) {
            return range_error(value);
        }

        let significant = raw_digits[first_non_zero..].trim_end_matches('0');
        if significant.len() > MAX_PRECISION_DIGITS {
            return precision_error();
        }

        Ok(Self {
            sign: if negative { -1 } else { 1 },
            digits: significant.to_string(),
            adjusted_exponent,
        })
    }

    pub fn add(&self, other: &Self) -> Result<Self, ProtocolError> {
        self.add_signed(other, other.sign)
    }

    pub fn sub(&self, other: &Self) -> Result<Self, ProtocolError> {
        self.add_signed(other, -other.sign)
    }

    pub fn to_plain_string(&self) -> String {
        if self.sign == 0 {
            return "0".to_string();
        }

        let scale = self.scale();
        let mut value = if scale <= 0 {
            format!("{}{}", self.digits, "0".repeat((-scale) as usize))
        } else if scale as usize >= self.digits.len() {
            format!(
                "0.{}{}",
                "0".repeat(scale as usize - self.digits.len()),
                self.digits
            )
        } else {
            let split = self.digits.len() - scale as usize;
            format!("{}.{}", &self.digits[..split], &self.digits[split..])
        };

        if self.sign < 0 {
            value.insert(0, '-');
        }
        value
    }

    pub fn normalized(&self) -> String {
        self.to_plain_string()
    }

    fn add_signed(&self, other: &Self, other_sign: i8) -> Result<Self, ProtocolError> {
        if self.sign == 0 {
            return other.with_sign(other_sign);
        }
        if other_sign == 0 {
            return Ok(self.clone());
        }

        let scale = self.scale().max(other.scale());
        let left = self.unscaled_abs(scale);
        let right = other.unscaled_abs(scale);

        let (sign, digits) = if self.sign == other_sign {
            (self.sign, add_abs(&left, &right))
        } else {
            match cmp_abs_digits(&left, &right) {
                Ordering::Greater => (self.sign, sub_abs(&left, &right)),
                Ordering::Less => (other_sign, sub_abs(&right, &left)),
                Ordering::Equal => return Ok(Self::zero()),
            }
        };

        let digits = trim_leading_zeros(&digits);
        let value = plain_from_unscaled(sign, digits, scale);
        Self::parse(&value)
    }

    fn with_sign(&self, sign: i8) -> Result<Self, ProtocolError> {
        if sign == 0 || self.sign == 0 {
            return Ok(Self::zero());
        }
        Ok(Self {
            sign,
            digits: self.digits.clone(),
            adjusted_exponent: self.adjusted_exponent,
        })
    }

    fn zero() -> Self {
        Self {
            sign: 0,
            digits: "0".to_string(),
            adjusted_exponent: 0,
        }
    }

    fn scale(&self) -> i64 {
        self.digits.len() as i64 - 1 - self.adjusted_exponent
    }

    fn unscaled_abs(&self, scale: i64) -> String {
        let own_scale = self.scale();
        debug_assert!(scale >= own_scale);
        let mut digits = self.digits.clone();
        digits.push_str(&"0".repeat((scale - own_scale) as usize));
        trim_leading_zeros(&digits).to_string()
    }

    fn cmp_abs(&self, other: &Self) -> Ordering {
        let left_scale = self.scale();
        let right_scale = other.scale();
        let scale = left_scale.max(right_scale);
        cmp_abs_digits(&self.unscaled_abs(scale), &other.unscaled_abs(scale))
    }
}

impl Ord for DynamoNumber {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.sign.cmp(&other.sign) {
            Ordering::Equal if self.sign < 0 => other.cmp_abs(self),
            Ordering::Equal => self.cmp_abs(other),
            ordering => ordering,
        }
    }
}

impl PartialOrd for DynamoNumber {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn split_exponent<'a>(unsigned: &'a str, original: &str) -> Result<(&'a str, i64), ProtocolError> {
    let Some(index) = unsigned.find(['e', 'E']) else {
        return Ok((unsigned, 0));
    };
    let mantissa = &unsigned[..index];
    let exponent = &unsigned[index + 1..];
    if mantissa.is_empty() || exponent.is_empty() || exponent.contains(['e', 'E']) {
        return invalid_number_error(original);
    }

    let (negative, digits) = match exponent.strip_prefix('-') {
        Some(value) => (true, value),
        None => (false, exponent.strip_prefix('+').unwrap_or(exponent)),
    };
    if digits.is_empty() || !digits.chars().all(|ch| ch.is_ascii_digit()) {
        return invalid_number_error(original);
    }

    let mut value = 0i64;
    for digit in digits.bytes() {
        value = value
            .checked_mul(10)
            .and_then(|value| value.checked_add((digit - b'0') as i64))
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Number attribute is outside DynamoDB range: {original}"),
                )
            })?;
    }
    Ok((mantissa, if negative { -value } else { value }))
}

fn split_mantissa<'a>(
    mantissa: &'a str,
    original: &str,
) -> Result<(&'a str, &'a str), ProtocolError> {
    if mantissa.is_empty() || mantissa.matches('.').count() > 1 {
        return invalid_number_error(original);
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty() {
        return invalid_number_error(original);
    }
    if !whole.chars().all(|ch| ch.is_ascii_digit())
        || !fraction.chars().all(|ch| ch.is_ascii_digit())
    {
        return invalid_number_error(original);
    }
    Ok((whole, fraction))
}

fn add_abs(left: &str, right: &str) -> String {
    let mut carry = 0u8;
    let mut output = Vec::with_capacity(left.len().max(right.len()) + 1);
    let mut left = left.bytes().rev();
    let mut right = right.bytes().rev();

    loop {
        let left = left.next().map(|digit| digit - b'0');
        let right = right.next().map(|digit| digit - b'0');
        if left.is_none() && right.is_none() && carry == 0 {
            break;
        }
        let sum = left.unwrap_or(0) + right.unwrap_or(0) + carry;
        output.push(b'0' + (sum % 10));
        carry = sum / 10;
    }

    output.reverse();
    String::from_utf8(output).expect("decimal digits are valid utf-8")
}

fn sub_abs(left: &str, right: &str) -> String {
    debug_assert!(cmp_abs_digits(left, right) != Ordering::Less);
    let mut borrow = 0i8;
    let mut output = Vec::with_capacity(left.len());
    let mut right = right.bytes().rev();

    for left in left.bytes().rev() {
        let mut digit = (left - b'0') as i8 - borrow;
        let rhs = right.next().map(|digit| (digit - b'0') as i8).unwrap_or(0);
        if digit < rhs {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        output.push(b'0' + (digit - rhs) as u8);
    }

    output.reverse();
    trim_leading_zeros(&String::from_utf8(output).expect("decimal digits are valid utf-8"))
        .to_string()
}

fn cmp_abs_digits(left: &str, right: &str) -> Ordering {
    let left = trim_leading_zeros(left);
    let right = trim_leading_zeros(right);
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn plain_from_unscaled(sign: i8, digits: &str, scale: i64) -> String {
    let mut value = if scale <= 0 {
        format!("{}{}", digits, "0".repeat((-scale) as usize))
    } else if scale as usize >= digits.len() {
        format!("0.{}{}", "0".repeat(scale as usize - digits.len()), digits)
    } else {
        let split = digits.len() - scale as usize;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if sign < 0 && value != "0" {
        value.insert(0, '-');
    }
    value
}

fn trim_leading_zeros(value: &str) -> &str {
    let trimmed = value.trim_start_matches('0');
    if trimmed.is_empty() { "0" } else { trimmed }
}

fn empty_number_error<T>() -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        "Number attributes must not be empty",
    ))
}

fn invalid_number_error<T>(value: &str) -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        format!("Invalid number attribute: {value}"),
    ))
}

fn precision_error<T>() -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        "Number attributes may contain at most 38 digits of precision",
    ))
}

fn range_error<T>(value: &str) -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        format!("Number attribute is outside DynamoDB range: {value}"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_normalizes_equivalent_numbers() {
        let ten = DynamoNumber::parse("10").unwrap();
        assert_eq!(ten, DynamoNumber::parse("1e1").unwrap());
        assert_eq!(ten, DynamoNumber::parse("10.0").unwrap());
        assert_eq!(DynamoNumber::parse("-0.00").unwrap().to_plain_string(), "0");
    }

    #[test]
    fn preserves_numeric_order_without_floats() {
        let values = ["-10", "-2", "-1", "0", "0.1", "2", "10"];
        let mut parsed = values
            .iter()
            .rev()
            .map(|value| DynamoNumber::parse(value).unwrap())
            .collect::<Vec<_>>();
        parsed.sort();
        assert_eq!(
            parsed
                .into_iter()
                .map(|value| value.to_plain_string())
                .collect::<Vec<_>>(),
            values
        );
    }

    #[test]
    fn enforces_dynamodb_precision_and_range() {
        assert!(DynamoNumber::parse("9.9999999999999999999999999999999999999e125").is_ok());
        assert!(DynamoNumber::parse("1e-130").is_ok());
        assert!(DynamoNumber::parse("1e126").is_err());
        assert!(DynamoNumber::parse("1e-131").is_err());
        assert!(DynamoNumber::parse("123456789012345678901234567890123456789").is_err());
    }

    #[test]
    fn rejects_non_decimal_numbers() {
        for value in ["", " ", "NaN", "Infinity", "1 2", "1e", ".", "+"] {
            assert!(DynamoNumber::parse(value).is_err(), "{value}");
        }
    }

    #[test]
    fn arithmetic_is_exact_decimal() {
        let left = DynamoNumber::parse("0.1").unwrap();
        let right = DynamoNumber::parse("0.2").unwrap();
        assert_eq!(left.add(&right).unwrap().to_plain_string(), "0.3");

        let left = DynamoNumber::parse("10").unwrap();
        let right = DynamoNumber::parse("1e1").unwrap();
        assert_eq!(left.sub(&right).unwrap().to_plain_string(), "0");
    }
}
