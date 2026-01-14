import asyncio
import aiomysql

async def test_connection():
    try:
        pool = await aiomysql.create_pool(
            host='localhost',
            port=3306,
            user='root',
            password='root',
            db='echallan_db',
            minsize=1,
            maxsize=5,
            autocommit=True,
            auth_plugin='mysql_native_password'
        )
        print("✅ MySQL connection pool created successfully!")
        
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT VERSION()")
                version = await cur.fetchone()
                print(f"✅ MySQL/MariaDB Version: {version[0]}")
                
                await cur.execute("SHOW DATABASES")
                databases = await cur.fetchall()
                print("✅ Databases:")
                for db in databases:
                    print(f"   - {db[0]}")
        
        pool.close()
        await pool.wait_closed()
        print("\n✅ All tests passed! MySQL connection is working.")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test_connection())
