from enum import StrEnum


class SlurmCommand(StrEnum):
    SBATCH = "sbatch"
    SACCT = "sacct"
    SCANCEL = "scancel"
    SCONTROL = "scontrol"
