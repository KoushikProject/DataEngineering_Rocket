
"""
ETL Framework Migration Script
Extracts configuration from FRMWRKCONFIG schema and generates SQL insert scripts
for the new etlframework schema. All INSERT statements are written to a separate SQL file.
"""

import pyodbc
import logging
from datetime import datetime
from typing import Optional, Tuple

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('migration.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Database connection configurations
ENVIRONMENTS = {
    "QA": r'Driver={SQL Server};Server=CRSDWSQLDEV02\SDW_QA;Database=STG_SRVC_WH;Trusted_Connection=yes',
    "DEV": r'Driver={SQL Server};Server=CRSDWSQLDEV02;Database=STG_SRVC_WH;Trusted_Connection=yes',
    "UAT": r'Driver={SQL Server};Server=CRSDWSQLUAT;Database=STG_SRVC_WH;Trusted_Connection=yes',
    "PROD": r'Driver={SQL Server};Server=CRSDWSQLPRD01\SDW_DATA;Database=SRVC_WH;Trusted_Connection=yes'
}

# Configuration constants
OUTPUT_SQL_FILE = 'migration_insert_scripts.sql'
DEFAULT_ENVIRONMENT = 'QA'


class SQLScriptWriter:
    """Handles writing SQL INSERT scripts to a separate file."""
    
    def __init__(self, output_file: str,project_name: str):
        self.output_file = output_file
        self.script_count = 0
        self.project_name = project_name

        self._initialize_file()
    
    def _initialize_file(self):
        """Initialize the SQL output file with header."""
        try:
            with open(self.output_file, 'w', encoding='utf-8') as f:
                f.write(f"-- ============================================================================\n")
                f.write(f"-- ETL Framework Migration - INSERT Scripts\n")
                f.write(f"-- Generated on: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write(f"-- Project: {project_name}\n")
                f.write(f"-- ============================================================================\n\n")
                f.write("BEGIN TRANSACTION;\n\n")
            logger.info(f"Initialized SQL script file: {self.output_file}")
        except Exception as e:
            logger.error(f"Failed to initialize SQL file: {e}")
            raise
    
    def write_insert(self, category: str, sql_statement: str, comment: str = ""):
        """Write an INSERT statement to the SQL file."""
        try:
            with open(self.output_file, 'a', encoding='utf-8') as f:
                f.write(f"-- {category.upper()}")
                if comment:
                    f.write(f" - {comment}")
                f.write(f"\n{sql_statement};\n\n")
            self.script_count += 1
            logger.info(f"Added {category} insert script ({self.script_count})")
        except Exception as e:
            logger.error(f"Failed to write SQL statement: {e}")
    
    def finalize_file(self):
        """Finalize the SQL file with commit statement."""
        try:
            with open(self.output_file, 'a', encoding='utf-8') as f:
                f.write("COMMIT TRANSACTION;\n\n")
                f.write(f"-- ============================================================================\n")
                f.write(f"-- Total INSERT scripts generated: {self.script_count}\n")
                f.write(f"-- ============================================================================\n")
            logger.info(f"Finalized SQL script file with {self.script_count} statements")
        except Exception as e:
            logger.error(f"Failed to finalize SQL file: {e}")


def get_max_id(column: str, table: str, cursor) -> int:
    """
    Get the maximum ID value from a table column.
    
    Args:
        column: Column name to get max value from
        table: Table name
        cursor: Database cursor
        
    Returns:
        Next available ID (max_id + 1) or 1 if no records exist
    """
    try:
        query = f'SELECT MAX({column}) FROM {table}'
        cursor.execute(query)
        max_id = cursor.fetchone()[0]
        return max_id + 1 if max_id is not None else 1
    except Exception as e:
        logger.error(f"Error getting max ID from {table}.{column}: {e}")
        return 1



def connect_to_database(environment: str = DEFAULT_ENVIRONMENT):
    """
    Establish database connection.
    
    Args:
        environment: Environment name (QA, DEV, UAT, PROD)
        
    Returns:
        Database connection object
    """
    try:
        conn = pyodbc.connect(ENVIRONMENTS[environment])
        logger.info(f"Successfully connected to {environment} environment")
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to {environment}: {e}")
        raise


def escape_sql_string(value: str) -> str:
    """Escape single quotes in SQL strings."""
    if value is None:
        return 'NULL'
    return str(value).replace("'", "''")


def run_migration(project_name: str , environment: str = DEFAULT_ENVIRONMENT):
    """
    Main migration function - extracts config and generates SQL insert scripts.
    
    Args:
        project_name: Name of the project to migrate
        environment: Database environment to connect to
    """
    conn = None
    sql_writer = None
    
    try:
        # Initialize SQL script writer
        sql_writer = SQLScriptWriter(OUTPUT_SQL_FILE,project_name)
        logger.info(f"Starting migration for project: {project_name}")
        
        # Connect to database
        conn = connect_to_database(environment)
        cursor = conn.cursor()
        
        # Get project data from legacy schema
        query = 'SELECT TOP 2* FROM FRMWRKCONFIG.project WHERE project = ?'
        cursor.execute(query, project_name)
        project_data = cursor.fetchall()
        
        if not project_data:
            logger.error(f"No project data found for: {project_name}")
            return
        
        # Get next available IDs
        job_id = get_max_id('job_id', 'etlframework.job_config', cursor)
        project_id = get_max_id('project_id', 'etlframework.project_config', cursor)
        
        # Generate project configuration insert
        project_insert = f"INSERT INTO etlframework.project_config (project_name, active_flag) VALUES ('{project_name}', 1)"
        sql_writer.write_insert('Project Config', project_insert, f'Project: {project_name}')
        
        # NOTE: Commented out actual database execution - scripts are generated in SQL file
        # cursor.execute(project_insert)

        
        # Process each project record
        for row in project_data:
            PROJECT, SOURCE, ROWID, SOURCEID, SEQUENCE, STAGINGID, SAVEMODE, STAGING, \
            DeltaID, KeyID, ActiveFlag, IncludeAudit, IncludeBatch, TruncateFlag, identityFlag = row

            
            logger.info(f"Processing - Project: {PROJECT}, Source: {SOURCE}, Sequence: {SEQUENCE}")

            if SOURCEID != -1:
            
                # ========================================================================
                # Get source details
                # ========================================================================
                query = 'SELECT * FROM FRMWRKCONFIG.sqlserversource WHERE sourceid = ?'
                cursor.execute(query, SOURCEID)
                source_result = cursor.fetchone()
                
                if not source_result:
                    logger.warning(f"No source configuration found for SOURCEID: {SOURCEID}")
                    continue
                
                PROJECT, SOURCEID, SERVER, FILTERFLAG, HASHFLAG, FILTERID, \
                HASHATTRIBUTES, SOURCE_QUERY, DBSERVERID, FETCHSIZE = source_result
            
                # ========================================================================
                # Process filter configuration (if exists)
                # ========================================================================
                if FILTERID!=-1:
                    filter_query = 'SELECT * FROM FRMWRKCONFIG.filter WHERE filterid = ?'
                    cursor.execute(filter_query, FILTERID)
                    
                    for filter_row in cursor.fetchall():
                        _, FILTERID, FILTERNAME, ROWID, QUERY, DBSERVERID, EncloseString = filter_row
                        
                        # Generate filter INSERT statement
                        insert_filter = (
                            f"INSERT INTO etlframework.delta_param_config "
                            f"(job_id, param_name, lookup_query, is_active) "
                            f"VALUES ({job_id}, '{escape_sql_string(FILTERNAME)}', '{escape_sql_string(QUERY)}', 1)"
                        )
                        sql_writer.write_insert('Filter Config', insert_filter, f'Filter: {FILTERNAME}')
                    
                   
                    # cursor.execute(insert_filter)
            if STAGINGID!=-1:

                # ============================== Staging Details ==============================
                # Get and process staging details
                # ========================================================================
                query = 'SELECT * FROM FRMWRKCONFIG.sqlserverstaging WHERE STAGINGID = ?'
                cursor.execute(query, STAGINGID)
                
                for stage_row in cursor.fetchall():
                    _, STAGINGID, TABLE, DBSERVERID = stage_row
                    
                    # Get schema information
                    query = 'SELECT * FROM FRMWRKCONFIG.configserver WHERE dbserverid = ?'
                    cursor.execute(query, DBSERVERID)
                    result = cursor.fetchone()
                    
                    if result:
                        DBSERVERID, SERVER, DATABASE, SCHEMA, USERNAME, PASSWORD, \
                        ACTIVEDIRAUTH, AZUREFLAG, PORT = result
                        
                        # Generate staging INSERT statement
                        insert_stage = (
                            f"INSERT INTO etlframework.staging_table_config "
                            f"(job_id, connection_id, staging_schema, staging_table_name) "
                            f"VALUES ({job_id}, 1, '{SCHEMA}', '{TABLE}')"
                        )
                        sql_writer.write_insert('Staging Config', insert_stage, f'Table: {SCHEMA}.{TABLE}')
                        
                       
                        # cursor.execute(insert_stage)
                    else:
                        logger.warning(f"No configuration found for DBSERVERID: {DBSERVERID}")
                        continue
            
            # ========================================================================
            # Get and process target/destination details
            # ========================================================================
            query = 'SELECT * FROM FRMWRKCONFIG.sqlserverdelta WHERE deltaid = ?'
            cursor.execute(query, DeltaID)
            delta_result = cursor.fetchone()
            
            if not delta_result:
                logger.warning(f"No delta configuration found for DeltaID: {DeltaID}")
                continue
            
            Project, DeltaID, DeltaTable, DeltaProc, DBServerID = delta_result
            
            # Get server configuration for target
            query = 'SELECT * FROM FRMWRKCONFIG.configserver WHERE dbserverid = ?'
            cursor.execute(query, DBServerID)
            server_result = cursor.fetchone()
            
            if not server_result:
                logger.warning(f"No server configuration found for DBServerID: {DBServerID}")
                continue
            
            DBSERVERID, SERVER, DATABASE, SCHEMA, USERNAME, PASSWORD, \
            ACTIVEDIRAUTH, AZUREFLAG, PORT = server_result
            
            # Generate destination INSERT statement
            insert_target = (
                f"INSERT INTO etlframework.destination_config "
                f"(job_id, connection_id, destination_schema, destination_table_name) "
                f"VALUES ({job_id}, 1, '{SCHEMA}', '{DeltaTable}')"
            )
            sql_writer.write_insert('Destination Config', insert_target, f'Target: {SCHEMA}.{DeltaTable}')
            
           
            # cursor.execute(insert_target)
            
            # ========================================================================
            # Generate job configuration INSERT statement
            # ========================================================================
            # Clean source query to escape single quotes
            clean_source_query ='' if SOURCEID == -1 else  escape_sql_string(SOURCE_QUERY)
            
            insert_job = (
                f"INSERT INTO etlframework.job_config "
                f"(project_id, source_id, source_table_or_query, transformation_type, sequence, is_active) "
                f"VALUES ({project_id}, 1, '{clean_source_query}', '{SAVEMODE}', {SEQUENCE}, 1)"
            )
            sql_writer.write_insert('Job Config', insert_job, f'Job ID: {job_id}, Sequence: {SEQUENCE}')
            
           
            # cursor.execute(insert_job)
            
            # Increment job_id for next iteration
            job_id += 1
        
        # Finalize SQL script file
        if sql_writer:
            sql_writer.finalize_file()
        
        logger.info("Migration completed successfully")
        print(f"\n{'='*70}")
        print(f"✓ Migration completed successfully!")
        print(f"✓ Total scripts generated: {sql_writer.script_count}")
        print(f"✓ SQL scripts saved to: {OUTPUT_SQL_FILE}")
        print(f"✓ Execution log saved to: migration.log")
        print(f"{'='*70}\n")
        
    except Exception as e:
        logger.error(f"Migration failed: {e}")
        print(f"\n✗ Migration failed: {e}")
        print(f"✗ Check migration.log for details\n")
        raise
    
    finally:
        # Ensure database connection is closed
        if conn:
            conn.close()
            logger.info("Database connection closed")


if __name__ == "__main__":
    """
    Main entry point for the migration script.
    Modify DEFAULT_PROJECT and DEFAULT_ENVIRONMENT constants at the top if needed.
    """
    try:
        project_name = input("Enter the project name to migrate: ")
        run_migration(project_name=project_name)
    except Exception as e:
        logger.error(f"Script execution failed: {e}")
        exit(1)
