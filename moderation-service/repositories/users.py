from asyncpg import Connection


async def create_user(
    connection: Connection,
    *,
    first_name: str,
    last_name: str,
    is_verified: bool,
    violations_qty: int,
) -> int:
    return await connection.fetchval(
        """
        insert into users (first_name, last_name, is_verified, violations_qty)
        values ($1, $2, $3, $4)
        returning id
        ;
        """,
        first_name,
        last_name,
        is_verified,
        violations_qty,
    )
