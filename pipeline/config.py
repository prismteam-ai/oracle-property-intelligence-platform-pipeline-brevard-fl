"""Shared pipeline configuration. Brevard County, FL."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
RAW = DATA / "raw"
STATE = DATA / "_state"

COUNTY_NAME = "BREVARD"
COUNTY_FIPS = "12009"
FDOR_CO_NO = 15  # Florida DOR county code for Brevard (verified: 347,497 parcels)

FDOR_LAYER = (
    "https://services9.arcgis.com/Gh9awoU677aKree0/ArcGIS/rest/services/"
    "Florida_Statewide_Parcel_Centroid_Version/FeatureServer/0"
)
FDOR_PAGE_SIZE = 2000          # server maxRecordCount
FDOR_SOURCE_SYSTEM = "FDOR_CADASTRAL_CENTROIDS_2025"

# Columns pulled from FDOR. Kept explicit so schema drift is visible in diffs.
FDOR_FIELDS = [
    "PARCEL_ID", "CO_NO", "ASMNT_YR",
    "PHY_ADDR1", "PHY_ADDR2", "PHY_CITY", "PHY_ZIPCD",
    "OWN_NAME", "OWN_ADDR1", "OWN_CITY", "OWN_STATE", "OWN_ZIPCD",
    "ACT_YR_BLT", "EFF_YR_BLT",
    "SALE_YR1", "SALE_MO1", "SALE_PRC1",
    "SALE_YR2", "SALE_MO2", "SALE_PRC2",
    "JV", "LND_VAL", "DOR_UC", "TOT_LVG_AR", "NO_BULDNG", "NO_RES_UNT",
]

ROOF_AGE_DEFAULT_THRESHOLD = 15

# Brevard municipalities, for owner_is_out_of_area determination.
BREVARD_CITIES = {
    "TITUSVILLE", "COCOA", "COCOA BEACH", "CAPE CANAVERAL", "ROCKLEDGE",
    "MERRITT ISLAND", "MELBOURNE", "WEST MELBOURNE", "MELBOURNE BEACH",
    "PALM BAY", "SATELLITE BEACH", "INDIALANTIC", "INDIAN HARBOUR BEACH",
    "MALABAR", "GRANT", "GRANT-VALKARIA", "VALKARIA", "PALM SHORES",
    "MELBOURNE VILLAGE", "MIMS", "SHARPES", "PORT ST JOHN", "VIERA",
    "BAREFOOT BAY", "MICCO", "SCOTTSMOOR", "PATRICK AFB", "PATRICK SFB",
    "CANAVERAL GROUP",
    # NOTE: "SEBASTIAN" was here on a since-verified-wrong assumption that
    # South Brevard (Micco/Barefoot Bay) uses it as a USPS mailing city.
    # Checked directly against real FDOR parcel data: zero Brevard parcels
    # use PHY_CITY='SEBASTIAN' -- only 'MICCO' and 'BAREFOOT BAY' (both
    # already listed above). Removed: it was dead weight here and actively
    # wrong for Overture Places, where it pulled in real Indian River County
    # businesses (the actual town of Sebastian, FL), confirmed by their
    # coordinates (lat < 27.86, south of Brevard's true county line).
}
