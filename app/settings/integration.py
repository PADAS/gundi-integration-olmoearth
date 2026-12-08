# Add your integration-specific settings here
from .base import env

# The OlmoEarth API token every monitor uses. Set it in the deployment's environment
# (a secret), never in this repository: the repository is public. When it is unset, a
# monitor falls back to the token saved in its Authenticate action.
OLMOEARTH_API_TOKEN = env.str("OLMOEARTH_API_TOKEN", None)

# The Prediction Result of the current month's global land change map. OlmoEarth
# publishes a new result each month; changing this value is how monthly monitors move
# on to it. Unset, monthly monitors have nothing to read and report so.
OLMOEARTH_GLOBAL_RESULT_ID = env.str("OLMOEARTH_GLOBAL_RESULT_ID", None)
