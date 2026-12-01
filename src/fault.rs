use crate::{Error, Result};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    AppendBody,
    AppendWatermark,
    SealFooter,
    SealWatermark,
    CatalogPublish,
    StageBody,
    StageReceipt,
    DeliveryTemp,
    DeliveryRename,
    DeliveryReceipt,
    DeliveryJournal,
    ImportRow,
    ImportState,
    RepairDestination,
    RepairPublish,
}

impl Stop {
    pub const ALL: [Self; 15] = [
        Self::AppendBody,
        Self::AppendWatermark,
        Self::SealFooter,
        Self::SealWatermark,
        Self::CatalogPublish,
        Self::StageBody,
        Self::StageReceipt,
        Self::DeliveryTemp,
        Self::DeliveryRename,
        Self::DeliveryReceipt,
        Self::DeliveryJournal,
        Self::ImportRow,
        Self::ImportState,
        Self::RepairDestination,
        Self::RepairPublish,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AppendBody => "append-body",
            Self::AppendWatermark => "append-watermark",
            Self::SealFooter => "seal-footer",
            Self::SealWatermark => "seal-watermark",
            Self::CatalogPublish => "catalog-publish",
            Self::StageBody => "stage-body",
            Self::StageReceipt => "stage-receipt",
            Self::DeliveryTemp => "delivery-temp",
            Self::DeliveryRename => "delivery-rename",
            Self::DeliveryReceipt => "delivery-receipt",
            Self::DeliveryJournal => "delivery-journal",
            Self::ImportRow => "import-row",
            Self::ImportState => "import-state",
            Self::RepairDestination => "repair-destination",
            Self::RepairPublish => "repair-publish",
        }
    }
}

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_str().fmt(f)
    }
}

impl FromStr for Stop {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|point| point.as_str() == text)
            .ok_or_else(|| Error::Invalid(format!("unknown stop point {text:?}")))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Fault(Option<Stop>);

impl Fault {
    pub fn at(point: Stop) -> Self {
        Self(Some(point))
    }

    pub(crate) fn check(self, point: Stop) -> Result<()> {
        if self.0 == Some(point) {
            return Err(Error::Interrupted(point));
        }
        Ok(())
    }
}
