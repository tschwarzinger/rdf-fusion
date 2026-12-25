//! The units of measure that are supported by `geof:distance` and `geof:buffer`.

/// A supported unit of measure.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Unit {
    /// A length. Contains the number of metres.
    Length(f64),
    /// An angle. Contains the number of degrees.
    Angle(f64),
}

impl Unit {
    /// Returns the unit with the given IRI or [None] if it is not supported.
    ///
    /// Besides the units of the OGC, the units of QUDT are supported.
    pub fn from_iri(iri: &str) -> Option<Self> {
        const OGC: &str = "http://www.opengis.net/def/uom/OGC/1.0/";
        const QUDT: [&str; 2] = [
            "http://qudt.org/vocab/unit/",
            "https://qudt.org/vocab/unit/",
        ];

        if let Some(name) = iri.strip_prefix(OGC) {
            return match name {
                "metre" => Some(Unit::Length(1.0)),
                "degree" => Some(Unit::Angle(1.0)),
                "radian" => Some(Unit::Angle(1f64.to_degrees())),
                _ => None,
            };
        }
        match QUDT.iter().find_map(|prefix| iri.strip_prefix(prefix))? {
            "M" => Some(Unit::Length(1.0)),
            "KiloM" => Some(Unit::Length(1000.0)),
            "DEG" => Some(Unit::Angle(1.0)),
            "RAD" => Some(Unit::Angle(1f64.to_degrees())),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_units() {
        let ogc = |name| {
            Unit::from_iri(&format!("http://www.opengis.net/def/uom/OGC/1.0/{name}"))
        };
        assert_eq!(ogc("metre"), Some(Unit::Length(1.0)));
        assert_eq!(ogc("degree"), Some(Unit::Angle(1.0)));
        assert_eq!(
            ogc("radian"),
            Some(Unit::Angle(180.0 / std::f64::consts::PI))
        );
        assert_eq!(ogc("unity"), None);
        assert_eq!(
            Unit::from_iri("http://qudt.org/vocab/unit/KiloM"),
            Some(Unit::Length(1000.0))
        );
        assert_eq!(Unit::from_iri("metre"), None);
    }
}
