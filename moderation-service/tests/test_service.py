from unittest.mock import Mock

import pytest

from models.schemas import ItemRequest
from services import model


@pytest.mark.parametrize(
    "is_verified_seller, images_qty, expected",
    [
        (True, 0, False),
        (True, 1, False),
        (True, 3, False),
        (False, 0, True),
        (False, 1, False),
        (False, 3, False),
    ],
)
@pytest.mark.anyio
async def test_predict(item_data, is_verified_seller, images_qty, expected):
    item_data["is_verified_seller"] = is_verified_seller
    item_data["images_qty"] = images_qty
    item = ItemRequest(**item_data)

    result = await model.predict(item)

    assert result is expected


@pytest.mark.anyio
async def test_model_delay(item_data, model_sleep, monkeypatch):
    random_delay = Mock(return_value=1.5)
    monkeypatch.setattr(model, "uniform", random_delay)

    await model.predict(ItemRequest(**item_data))

    random_delay.assert_called_once_with(0.1, 6.0)
    model_sleep.assert_called_once_with(1.5)
