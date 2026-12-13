/// Conditional order type
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum OrdType {
    STOP_MARKET = 0x0_u8, 
    STOP_LIMIT = 0x1_u8, 
    #[default]
    NullVal = 0xff_u8, 
}
impl From<u8> for OrdType {
    #[inline]
    fn from(v: u8) -> Self {
        match v {
            0x0_u8 => Self::STOP_MARKET, 
            0x1_u8 => Self::STOP_LIMIT, 
            _ => Self::NullVal,
        }
    }
}
impl From<OrdType> for u8 {
    #[inline]
    fn from(v: OrdType) -> Self {
        match v {
            OrdType::STOP_MARKET => 0x0_u8, 
            OrdType::STOP_LIMIT => 0x1_u8, 
            OrdType::NullVal => 0xff_u8,
        }
    }
}
impl core::str::FromStr for OrdType {
    type Err = ();

    #[inline]
    fn from_str(v: &str) -> core::result::Result<Self, Self::Err> {
        match v {
            "STOP_MARKET" => Ok(Self::STOP_MARKET), 
            "STOP_LIMIT" => Ok(Self::STOP_LIMIT), 
            _ => Ok(Self::NullVal),
        }
    }
}
impl core::fmt::Display for OrdType {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::STOP_MARKET => write!(f, "STOP_MARKET"), 
            Self::STOP_LIMIT => write!(f, "STOP_LIMIT"), 
            Self::NullVal => write!(f, "NullVal"),
        }
    }
}
