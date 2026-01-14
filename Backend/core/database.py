import aioodbc
import aiomysql
from aiomysql import IntegrityError
from datetime import datetime
from typing import Optional, Tuple, Dict
import re
import logging
from config import config


logger = logging.getLogger(__name__)

class DatabaseManager:
    def __init__(self):
        self.ssms_conn = None
        self.mysql_pool = None
    
    async def connect_ssms(self):
        """Establish connection to SQL Server (Optional for testing)."""
        try:
            dsn = (
                f'DRIVER={{SQL Server}};'
                f'SERVER={config.SSMS_SERVER};'
                f'DATABASE={config.SSMS_DATABASE};'
                f'Trusted_Connection=yes;'
            )
            self.ssms_conn = await aioodbc.connect(dsn=dsn)
            logger.info("Connected to SQL Server")
            return self.ssms_conn
        except Exception as e:
            logger.warning(f"SQL Server connection failed (SSMS attributes will be unavailable): {e}")
            self.ssms_conn = None
            return None
    
    async def create_mysql_pool(self):
        """Create MySQL connection pool (Optional for testing)."""
        try:
            self.mysql_pool = await aiomysql.create_pool(
                host=config.MYSQL_HOST,
                port=config.MYSQL_PORT,
                user=config.MYSQL_USER,
                password=config.MYSQL_PASSWORD,
                db=config.MYSQL_DATABASE,
                minsize=1,
                maxsize=10,
                autocommit=True,
                auth_plugin='mysql_native_password'
            )
            logger.info("MySQL connection pool created")
        except Exception as e:
            logger.warning(f"MySQL connection failed: {e}. Violations will not be saved to DB.")
            self.mysql_pool = None
            return None
    
    async def get_vehicle_attributes(self, vehicle_id: str) -> Tuple[Optional[str], Optional[str]]:
        """Retrieve plate corners and vehicle type from SQL Server."""
        query = "SELECT Attributes FROM dbo.Reads WHERE ReadId = ?;"
        plate_corners_pattern = r'<Attribute name="Plate Corners in LPR Image">(.*?)</Attribute>'
        vehicle_type_pattern = r'<Attribute name="Vehicle Type">([^<]+)</Attribute>'
        
        if self.ssms_conn is None:
            return None, None

        try:
            async with self.ssms_conn.cursor() as cursor:
                await cursor.execute(query, (vehicle_id,))
                row = await cursor.fetchone()

                if row:
                    attr = row[0]
                    plate_match = re.search(plate_corners_pattern, attr)
                    vehicle_type_match = re.search(vehicle_type_pattern, attr)

                    plate_corners = plate_match.group(1) if plate_match else None
                    vehicle_type = vehicle_type_match.group(1) if vehicle_type_match else None

                    return plate_corners, vehicle_type
                
            return None, None
        except Exception as e:
            logger.error(f"Failed to get vehicle attributes: {e}")
            return None, None
    
    async def save_violation(
        self, 
        data: Dict, 
        context_image_path: str, 
        plate_image_path: Optional[str],
        violation_type: str, 
        entry_status: str
    ):
        """Save violation data to MySQL database."""
        if self.mysql_pool is None:
            raise RuntimeError("MySQL pool not initialized")
        
        async with self.mysql_pool.acquire() as conn:
            async with conn.cursor() as cursor:
                try:
                    vehicle_no = data['Plate']
                    date = datetime.strptime(
                        f"{data['DateLocal']} {data['TimeLocal']}", 
                        "%m/%d/%Y %H:%M:%S"
                    )
                    location = data['SharpName']
                    xml_name = data.get('Path', 'API_UPLOAD')

                    insert_query = '''
                        INSERT INTO challan_list (
                            vehicle_no, violation_type, date, location, 
                            image_capture, vehicle_no_image, challan_verified_status, xml_name
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    '''
                    
                    await cursor.execute(
                        insert_query,
                        (vehicle_no, violation_type, date, location,
                         context_image_path, plate_image_path, entry_status, xml_name)
                    )
                    await conn.commit()
                    logger.info(f"Violation inserted for {vehicle_no}")
                    
                except IntegrityError as e:
                    if e.args[0] == 1062:  # Duplicate entry
                        update_query = '''
                            UPDATE challan_list
                            SET violation_type = %s, location = %s,
                                image_capture = %s, vehicle_no_image = %s,
                                challan_verified_status = %s, xml_name = %s
                            WHERE vehicle_no = %s AND date = %s
                        '''
                        await cursor.execute(
                            update_query,
                            (violation_type, location, context_image_path,
                             plate_image_path, entry_status, xml_name, vehicle_no, date)
                        )
                        await conn.commit()
                        logger.info(f"Violation updated for {vehicle_no}")
                    else:
                        raise
                except Exception as e:
                    logger.error(f"Database save error: {e}")
                    raise
    
    async def close(self):
        """Close all database connections."""
        if self.ssms_conn:
            await self.ssms_conn.close()
            logger.info("SQL Server connection closed")
        if self.mysql_pool:
            self.mysql_pool.close()
            await self.mysql_pool.wait_closed()
            logger.info("MySQL pool closed")
