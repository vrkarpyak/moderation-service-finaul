import pytest


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize(
    "db_user, db_item, expected",
    [(False, 0, True), (False, 1, False), (True, 0, False)],
    indirect=["db_user", "db_item"],
)
async def test_simple_predict(db_client, db_user, db_item, expected):
    response = db_client.get("/simple_predict", params={"item_id": db_item["id"]})
    full_response = db_client.post(
        "/predict",
        json={
            "item_id": db_item["id"],
            "seller_id": db_user["id"],
            "is_verified_seller": db_user["is_verified"],
            "name": db_item["name"],
            "description": db_item["description"],
            "category": db_item["category"],
            "images_qty": db_item["images_qty"],
        },
    )

    assert response.status_code == full_response.status_code == 200
    assert response.json() is full_response.json() is expected


@pytest.mark.integration
@pytest.mark.anyio
async def test_missing_item(db_client, db_connection, db_item):
    item_id = db_item["id"]
    await db_connection.execute("delete from advertisements where id = $1", item_id)

    response = db_client.get("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 404
    assert response.json() == {"detail": "item not found"}


def test_missing_item_id(client):
    response = client.get("/simple_predict")

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]


@pytest.mark.parametrize(
    "item_id",
    ["", "abc", "true", "1.5", "1.0", "1e2", "0", "-1", str(2**63)],
)
def test_invalid_item_id(client, item_id):
    response = client.get("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
