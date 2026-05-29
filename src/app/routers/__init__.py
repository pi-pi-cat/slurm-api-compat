from app.routers.job import router as job_router
from app.routers.slurm_rest import router as slurm_rest_router

__all__ = ["job_router", "slurm_rest_router"]
