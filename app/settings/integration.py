# Add your integration-specific settings here
from .base import env

# The connector's own OlmoEarth API token. Monthly monitors read the land change map
# without one; they use this to find and render satellite thumbnails. Set it in the
# deployment's environment (a secret), never in this repository: the repository is
# public. It is shared by every organization, so it is never used in an integration's
# own projects (handlers.api_token). Unset, a monthly monitor falls back to the token
# saved in its Authenticate action.
#
# In a deployment the token is a mounted secret file, named by
# OLMOEARTH_API_TOKEN_FILE and read each time a token is needed, so that a replaced
# token is picked up without a restart. When a file is named, OLMOEARTH_API_TOKEN is
# not used. OLMOEARTH_API_TOKEN holds the token itself, for running locally.
OLMOEARTH_API_TOKEN_FILE = env.str("OLMOEARTH_API_TOKEN_FILE", None)
OLMOEARTH_API_TOKEN = env.str("OLMOEARTH_API_TOKEN", None)

# The OlmoEarth origins OLMOEARTH_API_TOKEN may be sent to. An integration's owner
# sets its base URL, so the deployment's token goes only to an integration whose base
# URL is one of these; any other needs a token of its own. Comma-separated.
OLMOEARTH_API_TOKEN_ORIGINS = env.list(
    "OLMOEARTH_API_TOKEN_ORIGINS", ["https://olmoearth.allenai.org"]
)

# Where OlmoEarth publishes the global land change map, one dated folder per monthly
# run (app/olmoearth/land_change.py). Public: no account or token is needed.
OLMOEARTH_LAND_CHANGE_URL = env.str(
    "OLMOEARTH_LAND_CHANGE_URL", "https://data-cdn.olmoearth.allenai.org/land-change"
).rstrip("/")

# A run (its folder's name, YYYYMMDD) for monthly monitors to read instead of the
# newest, to hold them on one run or roll back. Unset, they follow the newest run.
OLMOEARTH_LAND_CHANGE_RUN = env.str("OLMOEARTH_LAND_CHANGE_RUN", None)
