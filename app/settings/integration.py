# Add your integration-specific settings here
from .base import env

# The OlmoEarth API token monthly monitors read the global map with. Set it in the
# deployment's environment (a secret), never in this repository: the repository is
# public. It is shared by every organization, so it is never used in an integration's
# own projects (handlers.api_token). Unset, a monthly monitor falls back to the token
# saved in its Authenticate action.
OLMOEARTH_API_TOKEN = env.str("OLMOEARTH_API_TOKEN", None)

# The Prediction Result of the current month's global land change map. OlmoEarth
# publishes a new result each month; changing this value is how monthly monitors move
# on to it. Unset, monthly monitors have nothing to read and report so.
OLMOEARTH_GLOBAL_RESULT_ID = env.str("OLMOEARTH_GLOBAL_RESULT_ID", None)
