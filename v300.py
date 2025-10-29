import pandas as pd
import numpy as np
import os
import re
from datetime import datetime
import warnings
from multiprocessing import Pool, cpu_count, Manager
from functools import partial
import logging
from concurrent.futures import ProcessPoolExecutor, as_completed
import gc

warnings.filterwarnings('ignore')

class BulkAlarmAssetValidator:
    def __init__(self, assets_file, alarm_file, output_folder):
        self.assets_file = assets_file
        self.alarm_file = alarm_file
        self.output_folder = output_folder
        self.errors = []
        
        # Create output folder if it doesn't exist
        os.makedirs(self.output_folder, exist_ok=True)
        
        # Setup logging
        self.setup_logging()
        
    def setup_logging(self):
        """Setup logging configuration"""
        log_file = os.path.join(self.output_folder, 'processing.log')
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(log_file),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
    
    def extract_states_from_points_vectorized(self, points_series):
        """Vectorized extraction of states from points string"""
        def extract_single(points_str):
            if pd.isna(points_str) or points_str == '':
                return {}
            
            states = {}
            # Pre-compiled pattern for better performance
            for match in re.finditer(r'([^:,]+):\s*([^,]+)', str(points_str)):
                key = match.group(1).strip()
                value = match.group(2).strip()
                states[key] = value
            return states
        
        return points_series.apply(extract_single)
    
    def create_asset_lookup(self, assets_sheets):
        """Create an optimized lookup dictionary for assets"""
        asset_lookup = {}
        
        for sheet_name, df in assets_sheets.items():
            if 'Display Name' not in df.columns or 'Points' not in df.columns:
                continue
                
            # Clean and prepare data
            df['Display Name'] = df['Display Name'].astype(str).str.strip()
            df['_states'] = self.extract_states_from_points_vectorized(df['Points'])
            
            # Create lookup dictionary
            for idx, row in df.iterrows():
                display_name = row['Display Name']
                if display_name not in asset_lookup:
                    asset_lookup[display_name] = row['_states']
        
        return asset_lookup
    
    def compare_states_bulk(self, alarm_states_list, asset_lookup, source_names):
        """Bulk comparison of states"""
        results = []
        
        for alarm_states, source_name in zip(alarm_states_list, source_names):
            if not alarm_states:
                results.append("⚠️unavailable")
                continue
                
            asset_states = asset_lookup.get(source_name, {})
            
            if not asset_states:
                results.append("⚠️unavailable")
                continue
            
            # Vectorized comparison
            validation_results = []
            for state_key, alarm_value in alarm_states.items():
                if state_key not in asset_states:
                    validation_results.append("⚠️unavailable")
                else:
                    asset_value = asset_states[state_key]
                    if asset_value.lower() in ['null', 'none', '']:
                        validation_results.append("⚠️unavailable")
                    elif alarm_value.lower() == asset_value.lower():
                        validation_results.append("✅Valid")
                    else:
                        validation_results.append("❌Not Valid")
            
            # Determine final result
            if "❌Not Valid" in validation_results:
                results.append("❌Not Valid")
            elif "⚠️unavailable" in validation_results:
                results.append("⚠️unavailable")
            elif validation_results:
                results.append("✅Valid")
            else:
                results.append("⚠️unavailable")
        
        return results
    
    def process_sheet_chunk(self, chunk_data):
        """Process a chunk of alarm data"""
        chunk_df, asset_lookup, chunk_id = chunk_data
        
        try:
            # Extract states for the chunk
            chunk_df['_states'] = self.extract_states_from_points_vectorized(chunk_df['Points'])
            
            # Get source names
            source_names = chunk_df['Source Name'].astype(str).str.strip().tolist()
            alarm_states_list = chunk_df['_states'].tolist()
            
            # Bulk compare
            results = self.compare_states_bulk(alarm_states_list, asset_lookup, source_names)
            
            # Assign results
            chunk_df['output'] = results
            
            # Drop temporary column
            chunk_df = chunk_df.drop('_states', axis=1)
            
            return chunk_id, chunk_df, None
            
        except Exception as e:
            return chunk_id, None, str(e)
    
    def process_sheet_parallel(self, alarm_sheet_name, alarm_df, asset_lookup, chunk_size=1000):
        """Process a single alarm sheet in parallel chunks"""
        try:
            # Check required columns
            required_alarm_cols = ['Source Name', 'Points']
            if not all(col in alarm_df.columns for col in required_alarm_cols):
                raise ValueError(f"Required columns missing in alarm sheet: {alarm_sheet_name}")
            
            # Initialize output column
            alarm_df['output'] = "⚠️unavailable"
            
            # Split dataframe into chunks
            num_chunks = max(1, len(alarm_df) // chunk_size)
            chunks = np.array_split(alarm_df, num_chunks)
            
            # Prepare chunk data
            chunk_data = [(chunk.copy(), asset_lookup, i) for i, chunk in enumerate(chunks)]
            
            # Process chunks in parallel
            num_workers = min(cpu_count(), len(chunks))
            results = []
            
            with ProcessPoolExecutor(max_workers=num_workers) as executor:
                futures = {executor.submit(self.process_sheet_chunk, data): data[2] 
                          for data in chunk_data}
                
                for future in as_completed(futures):
                    chunk_id, result_df, error = future.result()
                    if error:
                        self.logger.error(f"Chunk {chunk_id} error: {error}")
                    else:
                        results.append((chunk_id, result_df))
            
            # Combine results in order
            results.sort(key=lambda x: x[0])
            combined_df = pd.concat([df for _, df in results], ignore_index=True)
            
            return combined_df
            
        except Exception as e:
            error_msg = f"Error processing sheet '{alarm_sheet_name}': {str(e)}"
            self.errors.append(error_msg)
            self.logger.error(error_msg)
            return None
    
    def read_excel_optimized(self, file_path, chunk_size=50000):
        """Read Excel file with optimization for large files"""
        try:
            # First, get sheet names
            xl_file = pd.ExcelFile(file_path, engine='openpyxl')
            sheet_names = xl_file.sheet_names
            
            sheets = {}
            for sheet_name in sheet_names:
                try:
                    # Read in chunks if needed
                    df = pd.read_excel(xl_file, sheet_name=sheet_name)
                    
                    # Optimize memory usage
                    df = self.optimize_dataframe_memory(df)
                    sheets[sheet_name] = df
                    
                except Exception as e:
                    self.logger.warning(f"Failed to read sheet '{sheet_name}': {str(e)}")
            
            return sheets
            
        except Exception as e:
            self.logger.error(f"Failed to read Excel file: {str(e)}")
            raise
    
    def optimize_dataframe_memory(self, df):
        """Optimize dataframe memory usage"""
        for col in df.columns:
            col_type = df[col].dtype
            
            if col_type != 'object':
                if col_type.name.startswith('int'):
                    df[col] = pd.to_numeric(df[col], downcast='integer')
                elif col_type.name.startswith('float'):
                    df[col] = pd.to_numeric(df[col], downcast='float')
        
        return df
    
    def run(self):
        """Main execution function with optimizations"""
        try:
            start_time = datetime.now()
            
            # Read Excel files
            self.logger.info("Reading Excel files...")
            assets_sheets = self.read_excel_optimized(self.assets_file)
            alarm_sheets = self.read_excel_optimized(self.alarm_file)
            
            self.logger.info(f"Found {len(assets_sheets)} asset sheets and {len(alarm_sheets)} alarm sheets")
            
            # Create optimized asset lookup
            self.logger.info("Creating asset lookup table...")
            asset_lookup = self.create_asset_lookup(assets_sheets)
            self.logger.info(f"Asset lookup created with {len(asset_lookup)} unique assets")
            
            # Free memory
            del assets_sheets
            gc.collect()
            
            # Process each alarm sheet
            output_sheets = {}
            
            for alarm_sheet_name, alarm_df in alarm_sheets.items():
                self.logger.info(f"\nProcessing alarm sheet: {alarm_sheet_name} ({len(alarm_df)} rows)")
                
                # Determine chunk size based on dataframe size
                chunk_size = min(5000, max(1000, len(alarm_df) // (cpu_count() * 2)))
                
                result_df = self.process_sheet_parallel(
                    alarm_sheet_name, 
                    alarm_df.copy(), 
                    asset_lookup,
                    chunk_size=chunk_size
                )
                
                if result_df is not None:
                    output_sheets[alarm_sheet_name] = result_df
                    self.logger.info(f"✓ Successfully processed sheet: {alarm_sheet_name}")
                else:
                    self.logger.error(f"✗ Failed to process sheet: {alarm_sheet_name}")
                
                # Free memory after each sheet
                gc.collect()
            
            # Write output Excel file
            if output_sheets:
                output_file = os.path.join(self.output_folder, 'data_out.xlsx')
                
                # Write with optimization
                with pd.ExcelWriter(output_file, engine='xlsxwriter') as writer:
                    workbook = writer.book
                    
                    # Add formats for better performance
                    workbook.use_zip64()
                    
                    for sheet_name, df in output_sheets.items():
                        df.to_excel(writer, sheet_name=sheet_name, index=False)
                
                self.logger.info(f"\n✓ Output written to: {output_file}")
            
            # Write error log if any errors occurred
            if self.errors:
                error_file = os.path.join(self.output_folder, 'processing_errors.txt')
                with open(error_file, 'w') as f:
                    f.write("Processing Errors Log\n")
                    f.write("=" * 50 + "\n")
                    f.write(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
                    
                    for error in self.errors:
                        f.write(f"- {error}\n")
                
                self.logger.warning(f"Errors logged to: {error_file}")
            
            # Processing time
            end_time = datetime.now()
            processing_time = (end_time - start_time).total_seconds()
            self.logger.info(f"\n✓ Processing complete! Total time: {processing_time:.2f} seconds")
            
        except Exception as e:
            self.logger.error(f"Fatal error: {str(e)}")
            
            # Write fatal error to file
            error_file = os.path.join(self.output_folder, 'fatal_error.txt')
            with open(error_file, 'w') as f:
                f.write("Fatal Error\n")
                f.write("=" * 50 + "\n")
                f.write(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
                f.write(f"Error: {str(e)}\n")

def main():
    # File paths
    assets_file = 'Assets.xlsx'
    alarm_file = 'Alarm.xlsx'
    output_folder = 'output'
    
    # Check if input files exist
    if not os.path.exists(assets_file):
        print(f"Error: Assets file '{assets_file}' not found!")
        return
    
    if not os.path.exists(alarm_file):
        print(f"Error: Alarm file '{alarm_file}' not found!")
        return
    
    # Create validator instance and run
    validator = BulkAlarmAssetValidator(assets_file, alarm_file, output_folder)
    validator.run()

if __name__ == "__main__":
    main()
