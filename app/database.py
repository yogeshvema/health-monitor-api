import boto3
from boto3.dynamodb.conditions import Key, Attr
from typing import Dict, List, Optional
from datetime import datetime , timedelta
import json
import os
from decimal import Decimal
from decimal import Decimal
from collections.abc import Mapping, Iterable

def sanitize_for_dynamodb(value):
    if isinstance(value, float):
        return Decimal(str(value))
    elif isinstance(value, Mapping):
        return {k: sanitize_for_dynamodb(v) for k, v in value.items()}
    elif isinstance(value, Iterable) and not isinstance(value, (str, bytes)):
        return [sanitize_for_dynamodb(v) for v in value]
    else:
        return value


# Initialize DynamoDB
dynamodb = boto3.resource(
    'dynamodb',
    region_name=os.getenv('AWS_REGION', 'ap-south-1')
)

class DynamoDBManager:
    def __init__(self):
        self.monitors_table_name = 'monitoring_service_monitors'
        self.service_health_table_name = 'monitoring_service_health'
        self._ensure_tables_exist()
    
    def _ensure_tables_exist(self):
        """Create tables if they don't exist (automatic setup!)"""
        
        # Create monitors table
        try:
            self.monitors_table = dynamodb.Table(self.monitors_table_name)
            self.monitors_table.load()  # Check if table exists
            print(f"✅ Table '{self.monitors_table_name}' already exists")
        except:
            print(f"📦 Creating table '{self.monitors_table_name}'...")
            self.monitors_table = dynamodb.create_table(
                TableName=self.monitors_table_name,
                KeySchema=[
                    {'AttributeName': 'monitor_id', 'KeyType': 'HASH'}  # Partition key
                ],
                AttributeDefinitions=[
                    {'AttributeName': 'monitor_id', 'AttributeType': 'N'},
                    {'AttributeName': 'user_id', 'AttributeType': 'S'}
                ],
                GlobalSecondaryIndexes=[
                    {
                        'IndexName': 'user_id-index',
                        'KeySchema': [
                            {'AttributeName': 'user_id', 'KeyType': 'HASH'}
                        ],
                        'Projection': {'ProjectionType': 'ALL'},
                    }
                ],
                BillingMode='PAY_PER_REQUEST'  # Auto-scaling, no capacity planning needed!
            )
            self.monitors_table.wait_until_exists()
            print(f"✅ Table '{self.monitors_table_name}' created successfully!")
        
        # Create service health table
        try:
            self.health_table = dynamodb.Table(self.service_health_table_name)
            self.health_table.load()
            print(f"✅ Table '{self.service_health_table_name}' already exists")
        except:
            print(f"📦 Creating table '{self.service_health_table_name}'...")
            self.health_table = dynamodb.create_table(
                TableName=self.service_health_table_name,
                KeySchema=[
                    {'AttributeName': 'instance_id', 'KeyType': 'HASH'}
                ],
                AttributeDefinitions=[
                    {'AttributeName': 'instance_id', 'AttributeType': 'S'}
                ],
                BillingMode='PAY_PER_REQUEST'
            )
            self.health_table.wait_until_exists()
            print(f"✅ Table '{self.service_health_table_name}' created successfully!")
    
    # ===== MONITOR OPERATIONS =====
    
    def save_monitor(self, monitor_id: int, monitor_data: dict):
        """Save or update a monitor"""
        item = {
            'monitor_id': monitor_id,
            'user_id': monitor_data['user_id'],
            'url': monitor_data['url'],
            'interval': monitor_data['interval'],
            'pass_threshold': monitor_data['pass_threshold'],
            'fail_threshold': monitor_data['fail_threshold'],
            'auth_token': monitor_data.get('auth_token'),
            'chat_id': monitor_data.get('chat_id'),
            'email': monitor_data.get('email'),
            'pass_count': monitor_data['pass_count'],
            'fail_count': monitor_data['fail_count'],
            'recent_results': json.dumps(monitor_data['recent_results']),  # Store as JSON string
            'status': monitor_data['status'],
            'last_checked': monitor_data.get('last_checked'),
            'last_response_time': monitor_data.get('last_response_time'),
            'created_at': datetime.utcnow().isoformat(),
            'updated_at': datetime.utcnow().isoformat()
        }
        
        ssafe_item = sanitize_for_dynamodb(item)
        self.monitors_table.put_item(Item=ssafe_item)
    
    def get_monitor(self, monitor_id: int) -> Optional[dict]:
        """Get a monitor by ID"""
        response = self.monitors_table.get_item(
            Key={'monitor_id': monitor_id}
        )
        
        if 'Item' in response:
            item = response['Item']
            # Convert JSON string back to list
            item['recent_results'] = json.loads(item.get('recent_results', '[]'))
            return item
        return None
    
    
    def get_all_monitors(self) -> Dict[int, dict]:
        """Get all monitors (for loading into memory at startup)"""
        response = self.monitors_table.scan()
        monitors = {}
        
        for item in response['Items']:
            monitor_id = int(item['monitor_id'])
            item['recent_results'] = json.loads(item.get('recent_results', '[]'))
            monitors[monitor_id] = item
        
        return monitors
    
    def get_monitors_by_user(self, user_id: str) -> List[dict]:
        """Get all monitors for a specific user"""
        response = self.monitors_table.query(
            IndexName='user_id-index',
            KeyConditionExpression=Key('user_id').eq(user_id)
        )
        
        monitors = []
        for item in response['Items']:
            item['recent_results'] = json.loads(item.get('recent_results', '[]'))
            monitors.append(item)
        
        return monitors
    
    def delete_monitor(self, monitor_id: int):
        """Delete a monitor"""
        self.monitors_table.delete_item(
            Key={'monitor_id': monitor_id}
        )
    
    def update_monitor(self, monitor_id: int, updates: dict):
        """Update specific fields of a monitor"""
        update_expr = "SET "
        expr_attr_values = {}
        expr_attr_names = {}
    
        for key, value in updates.items():
            attr_name = key

             # Handle DynamoDB reserved keyword
            if key == "status":
               attr_name = "#status"
               expr_attr_names["#status"] = "status"

            if key == 'recent_results':
             value = json.dumps(value)

            update_expr += f"{attr_name} = :{key}, "
            expr_attr_values[f":{key}"] = sanitize_for_dynamodb(value)
    
        update_expr += "updated_at = :updated_at"
        expr_attr_values[':updated_at'] = datetime.utcnow().isoformat()
    
        params = {
        "Key": {"monitor_id": monitor_id},
        "UpdateExpression": update_expr,
        "ExpressionAttributeValues": expr_attr_values
        }

    # Only include this if a reserved keyword was used
        if expr_attr_names:
           params["ExpressionAttributeNames"] = expr_attr_names

        self.monitors_table.update_item(**params)

    
    # ===== SERVICE HEALTH OPERATIONS =====
    
    def save_service_health(self, instance_id: str, health_data: dict):
        """Save service health metrics"""
        item = {
            'instance_id': instance_id,
            'last_check_time': health_data.get('last_check_time'),
            'background_loop_running': health_data.get('background_loop_running', False),
            'total_checks_performed': health_data.get('total_checks_performed', 0),
            'last_error': json.dumps(health_data.get('last_error')) if health_data.get('last_error') else None,
            'startup_time': health_data.get('startup_time'),
            'updated_at': datetime.utcnow().isoformat()
        }
        
        safe_item = sanitize_for_dynamodb(item)
        self.health_table.put_item(Item=safe_item)
    
    def get_service_health(self, instance_id: str) -> Optional[dict]:
        """Get service health for an instance"""
        response = self.health_table.get_item(
            Key={'instance_id': instance_id}
        )
        
        if 'Item' in response:
            item = response['Item']
            if item.get('last_error'):
                item['last_error'] = json.loads(item['last_error'])
            return item
        return None
    
    def get_all_service_health(self) -> List[dict]:
        """Get health status of all instances"""
        response = self.health_table.scan()
        
        health_records = []
        for item in response['Items']:
            if item.get('last_error'):
                item['last_error'] = json.loads(item['last_error'])
            health_records.append(item)
        
        return health_records
    
    # ===== COUNTER MANAGEMENT =====
    
    def get_next_monitor_id(self) -> int:
        try:
            response = self.health_table.update_item(
                Key={'instance_id': 'GLOBAL_MONITOR_COUNTER'},
                UpdateExpression='ADD monitor_counter :inc',
                ExpressionAttributeValues={':inc': 1},
                ReturnValues='UPDATED_NEW'
            )
            return int(response['Attributes']['monitor_counter'])
        except Exception as e:
            # First time initialization
            self.health_table.put_item(
                Item={
                    'instance_id': 'GLOBAL_MONITOR_COUNTER',
                    'monitor_counter': 1
                }
            )
            return 1
     # ===== LEADER ELECTION (for ASG) =====
    def try_acquire_leadership(self, instance_id: str, lease_duration: int = 60) -> bool:
        """Try to become the leader instance (only leader does health checks)"""
        try:
            self.health_table.put_item(
                Item={
                    'instance_id': 'CLUSTER_LEADER',
                    'leader_instance_id': instance_id,
                    'lease_expires_at': (datetime.utcnow() + timedelta(seconds=lease_duration)).isoformat(),
                    'updated_at': datetime.utcnow().isoformat()
                },
                ConditionExpression='attribute_not_exists(instance_id) OR lease_expires_at < :now',
                ExpressionAttributeValues={
                    ':now': datetime.utcnow().isoformat()
                }
            )
            return True
        except:
            return False
    
    def am_i_leader(self, instance_id: str) -> bool:
        """Check if this instance is currently the leader"""
        try:
            response = self.health_table.get_item(
                Key={'instance_id': 'CLUSTER_LEADER'}
            )
            if 'Item' in response:
                item = response['Item']
                # Check if lease is still valid and belongs to me
                if item.get('leader_instance_id') == instance_id:
                    expires_at = datetime.fromisoformat(item['lease_expires_at'])
                    if expires_at > datetime.utcnow():
                        return True
            return False
        except:
            return False
    
    def record_notification_sent(self, monitor_id: int, notification_type: str) -> bool:
        """
        Record that a notification was sent (prevents duplicate notifications in ASG)
        Returns True if this is a NEW notification, False if already sent recently
        """
        try:
            ttl = int((datetime.utcnow() + timedelta(minutes=5)).timestamp())
            
            self.health_table.put_item(
                Item={
                    'instance_id': f'NOTIF_{monitor_id}_{notification_type}',
                    'monitor_id': monitor_id,
                    'type': notification_type,
                    'sent_at': datetime.utcnow().isoformat(),
                    'ttl': ttl  # Auto-delete after 5 minutes
                },
                ConditionExpression='attribute_not_exists(instance_id)'
            )
            return True  # Successfully recorded = first notification
        except:
            return False  # Already exists = duplicate notification
    


# ===== SYNC HELPERS =====

class MonitorSync:
    def __init__(self, db_manager: DynamoDBManager):
        self.db = db_manager
    
    async def load_monitors_from_db(self) -> Dict[int, dict]:
        """Load all monitors from DynamoDB into memory at startup"""
        print("📥 Loading monitors from DynamoDB...")
        monitors = self.db.get_all_monitors()
        print(f"✅ Loaded {len(monitors)} monitors from database")
        return monitors
    
    async def save_monitor_to_db(self, monitor_id: int, monitor_data: dict):
        """Save a single monitor to DynamoDB"""
        self.db.save_monitor(monitor_id, monitor_data)
    
    async def update_monitor_in_db(self, monitor_id: int, monitor_data: dict):
        """Update monitor in DynamoDB after status change"""
        # Save only the fields that changed
        updates = {
            'pass_count': monitor_data['pass_count'],
            'fail_count': monitor_data['fail_count'],
            'recent_results': monitor_data['recent_results'],
            'status': monitor_data['status'],
            'last_checked': monitor_data.get('last_checked'),
            'last_response_time': monitor_data.get('last_response_time')
        }
        self.db.update_monitor(monitor_id, updates)
    
    async def delete_monitor_from_db(self, monitor_id: int):
        """Delete monitor from DynamoDB"""
        self.db.delete_monitor(monitor_id)
    
    async def get_next_monitor_id(self) -> int:
        """Get next available monitor ID"""
        return self.db.get_next_monitor_id()
    
    async def save_service_health(self, instance_id: str, health_data: dict):
        """Save service health to DynamoDB"""
        self.db.save_service_health(instance_id, health_data)
    


# ===== SINGLETON INSTANCE =====

# Create a single instance to be used throughout the app
db_manager = DynamoDBManager()
monitor_sync = MonitorSync(db_manager)

print("✅ DynamoDB initialized - Zero manual setup needed!")
print("💡 Tables will be created automatically on first use")