import pytest

from Pegasus.db.errors import StampedeDBNotFoundError
from Pegasus.service.dashboard.queries import (
    MasterDatabase,
    MasterDBNotFoundError,
    WorkflowInfo,
)


@pytest.mark.parametrize(
    "cls,error",
    [(MasterDatabase, MasterDBNotFoundError), (WorkflowInfo, StampedeDBNotFoundError)],
)
def test_missing_db_maps_to_not_found(tmp_path, cls, error):
    path = tmp_path / "missing.db"
    with pytest.raises(error):
        cls(f"sqlite:///{path}")
    # the dashboard must not leave an empty database behind
    assert not path.exists()
