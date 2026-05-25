from slurm_api_compat.api import create_app
from slurm_api_compat.config import load_settings


app = create_app(settings=load_settings())
