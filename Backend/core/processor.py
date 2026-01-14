import os
import asyncio
import aiofiles
import xml.etree.ElementTree as ET
import time
from pathlib import Path
from typing import Dict, Optional
import logging
from config import config
from core.detector import ViolationDetector
from core.database import DatabaseManager

logger = logging.getLogger(__name__)

class ViolationProcessor:
    def __init__(self, detector: ViolationDetector, db_manager: DatabaseManager):
        self.detector = detector
        self.db_manager = db_manager
        self.executor = detector.executor
    
    async def save_image(self, image, plate: str, suffix: str = "") -> str:
        """Save image to disk asynchronously."""
        def save():
            # Sanitize plate number for filename
            safe_plate = "".join(c for c in plate if c.isalnum() or c in ('-', '_'))
            filename = f"{safe_plate}_{suffix}.jpg" if suffix else f"{safe_plate}.jpg"
            image_path = Path(config.IMAGE_OUTPUT_DIR) / filename
            
            logger.info(f"Saving image to: {image_path}")
            
            # Handle both YOLO result objects and PIL images
            if hasattr(image, 'save'):
                image.save(image_path)
            elif hasattr(image, 'plot'):
                from PIL import Image as PILImage
                import numpy as np
                img_array = image.plot()
                pil_img = PILImage.fromarray(img_array)
                pil_img.save(image_path)
            else:
                raise ValueError("Unsupported image type")
            
            logger.info(f"Image saved successfully: {filename}")
            return str(filename)
        
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self.executor, save)
    
    async def parse_xml_content(self, xml_content: str) -> Optional[Dict]:
        """Parse XML content string and extract vehicle data (nested + namespace + case-insensitive)."""
        try:
            root = ET.fromstring(xml_content)

            # robust resolver
            def get_text(tag):
                tag_lower = tag.lower()
                for elem in root.iter():
                    clean_tag = elem.tag.split("}")[-1].lower()  # remove namespace + case-insensitive
                    if clean_tag == tag_lower:
                        return elem.text
                return None

            data = {
                'HitID': get_text('HitID'),
                'VehicleID': get_text('VehicleID'),
                'Plate': get_text('Plate'),
                'DateLocal': get_text('DateLocal'),
                'TimeLocal': get_text('TimeLocal'),
                'SharpName': get_text('SharpName'),
                'ContextImage': get_text('ContextImage'),
                'PlateImage': get_text('PlateImage'),
                'Path': 'API_UPLOAD'
            }

            return data

        except Exception as e:
            logger.error(f"Failed to parse XML content: {e}")
            return None

    
    async def read_xml_file(self, file_path: str) -> Optional[Dict]:
        """Read and parse XML file from disk with full nested + namespace + case-insensitive support."""
        try:
            async with aiofiles.open(file_path, 'r', encoding='utf-8') as file:
                content = await file.read()

            root = ET.fromstring(content)

            # --- Robust tag finder (nested + namespace + case-insensitive) ---
            def get_text(tag):
                tag_lower = tag.lower()

                for elem in root.iter():
                    clean_tag = elem.tag.split("}")[-1].lower()   # remove namespace
                    if clean_tag == tag_lower:
                        return elem.text
                return None

            data = {
                'HitID': get_text('HitID'),
                'VehicleID': get_text('VehicleID'),
                'Plate': get_text('Plate'),
                'DateLocal': get_text('DateLocal'),
                'TimeLocal': get_text('TimeLocal'),
                'SharpName': get_text('SharpName'),
                'ContextImage': get_text('ContextImage'),
                'PlateImage': get_text('PlateImage'),
                'Path': file_path
            }

            return data

        except Exception as e:
            logger.error(f"Failed to read XML {file_path}: {e}")
            return None

    
    async def process_single_vehicle(self, data: Dict) -> Dict:
        """Process a single vehicle detection."""
        result = {
            'success': False,
            'violation_detected': False,
            'vehicle_id': data.get('VehicleID'),
            'plate': data.get('Plate'),
            'message': ''
        }
        
        try:
            vehicle_id = data['VehicleID']
            plate = data['Plate']
            HitId = data.get('HitID')
            # Get vehicle attributes (SSMS lookup)
            corner_point, v_type = await self.db_manager.get_vehicle_attributes(vehicle_id)
            
            # Filter by vehicle type (only if lookup was successful)
            if corner_point is not None and v_type not in ["Motorcycle", "-", None]:
                result['message'] = f"Skipped: vehicle type '{v_type}'"
                logger.debug(f"Skipping {plate}: type={v_type}, corners={corner_point}")
                return result
            
            if corner_point is None:
                logger.warning(f"Could not retrieve attributes for {plate} (SSMS unavailable or ID not found). Proceeding with detection anyway.")
            
            # Get context image
            context_image_b64 = data.get('ContextImage')
            if not context_image_b64:
                result['message'] = "No context image provided"
                logger.warning(f"No context image for {plate}")
                return result
            
            # Convert and detect
            context_img = await self.detector.str_to_img(context_image_b64)
            results = await self.detector.detect(context_img)
            
            if not results or len(results) == 0:
                result['message'] = "No detection results"
                return result
            
            detection_result = results[0]
            
            # Check if any objects detected
            if len(detection_result.boxes.cls) == 0:
                result['message'] = "No objects detected"
                logger.debug(f"No objects detected for {plate}")
                return result
            
            # Extract class IDs
            class_ids = [int(cls) for cls in detection_result.boxes.cls.tolist()]
            
            # Classify violation
            violation_type, entry_status = self.detector.classify_violation(class_ids)
            
            if not violation_type:
                result['message'] = f"No violation (detected classes: {class_ids})"
                logger.debug(f"No violation detected for {plate}")
                return result
            
            # Save images
            context_image_path = await self.save_image(detection_result, plate, "context")
            
            plate_image_path = None
            plate_image_b64 = data.get('PlateImage')
            if plate_image_b64:
                plate_img = await self.detector.str_to_img(plate_image_b64)
                plate_image_path = await self.save_image(plate_img, plate, "plate")
            
            # Save to database
            await self.db_manager.save_violation(
                data, context_image_path, plate_image_path,
                violation_type, entry_status
            )
            
            result['success'] = True
            result['violation_detected'] = True
            result['violation_type'] = violation_type
            result['entry_status'] = entry_status
            result['context_image'] = context_image_path
            result['plate_image'] = plate_image_path
            result['message'] = f"Violation recorded: {entry_status}"
            
            logger.info(f"Violation recorded: {plate} - {entry_status} - HitID {HitId}")
            return result
            
        except Exception as e:
            result['message'] = f"Error: {str(e)}"
            logger.error(f"Error processing {data.get('Plate', 'unknown')}: {e}", exc_info=True)
            return result
    
    async def process_xml_folder(self, time_window_hours: float = 1.0) -> Dict:
        """Process all XML files in folder within time window."""
        folder_path = Path(config.XML_FOLDER)
        time_threshold = time.time() - (time_window_hours * 3600)
        
        xml_files = []
        for file_path in folder_path.glob('*.xml'):
            if file_path.stat().st_mtime >= time_threshold:
                xml_files.append(file_path)
        logger.info(f"Found {len(xml_files)} XML files to process")
        
        stats = {
            'total': len(xml_files),
            'processed': 0,
            'violations': 0,
            'errors': 0
        }
        
        for file_path in xml_files:
            data = await self.read_xml_file(str(file_path))
            if data:
                hitid =data.get("HitID")
                stats['processed'] += 1
                result = await self.process_single_vehicle(data)
                if result['success'] and result['violation_detected']:
                
                    stats['violations'] += 1
            else:
                stats['errors'] += 1
        
        return stats