from app.core.config import get_settings
from app.main import create_app


app = create_app(settings=get_settings())
