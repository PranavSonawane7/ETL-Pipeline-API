"""
IBM DOORS Next Generation (DNG) API Client
===========================================
Fetch users, requirements, and other data from DNG
"""
import base64
import logging
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
import httpx

logger = logging.getLogger(__name__)


@dataclass
class DNGUser:
    """DNG User representation"""
    user_id: str
    name: str
    email: Optional[str] = None
    roles: List[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "user_id": self.user_id,
            "name": self.name,
            "email": self.email,
            "roles": self.roles or []
        }


class DNGClient:
    """
    Client for IBM DOORS Next Generation (DNG) REST API
    
    Usage:
        client = DNGClient(
            base_url="https://your-dng-server.com",
            username="your_username",
            password="your_password"
        )
        
        # Fetch all users
        users = client.get_users()
        
        # Fetch specific user
        user = client.get_user("user_id")
    """
    
    def __init__(
        self,
        base_url: str,
        username: str,
        password: str,
        timeout: int = 30,
        verify_ssl: bool = True
    ):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self.verify_ssl = verify_ssl
        
        # Create Basic Auth header
        credentials = f"{username}:{password}"
        encoded = base64.b64encode(credentials.encode()).decode()
        self.auth_header = f"Basic {encoded}"
        
        self.headers = {
            "Authorization": self.auth_header,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "OSLC-Core-Version": "2.0"
        }
        
        self.client = httpx.Client(
            base_url=self.base_url,
            headers=self.headers,
            timeout=self.timeout,
            verify=self.verify_ssl
        )
    
    def _request(self, method: str, endpoint: str, **kwargs) -> Dict[str, Any]:
        """Make authenticated request to DNG API"""
        try:
            response = self.client.request(method, endpoint, **kwargs)
            response.raise_for_status()
            return response.json()
        except httpx.HTTPStatusError as e:
            logger.error(f"DNG API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"DNG request failed: {e}")
            raise
    
    # ==================== User Management ====================
    
    def get_users(self, project_area: Optional[str] = None) -> List[DNGUser]:
        """
        Fetch all users from DNG
        
        Args:
            project_area: Optional project area URI to filter users
            
        Returns:
            List of DNGUser objects
        """
        # JTS Users endpoint
        endpoint = "/jts/users"
        
        params = {}
        if project_area:
            params["projectArea"] = project_area
        
        try:
            data = self._request("GET", endpoint, params=params)
            
            users = []
            # Handle different response formats
            user_list = data if isinstance(data, list) else data.get("users", [])
            
            for user_data in user_list:
                user = DNGUser(
                    user_id=user_data.get("userId") or user_data.get("uri", ""),
                    name=user_data.get("name") or user_data.get("title", ""),
                    email=user_data.get("emailAddress") or user_data.get("email"),
                    roles=user_data.get("roles", [])
                )
                users.append(user)
            
            return users
            
        except Exception as e:
            logger.error(f"Failed to fetch DNG users: {e}")
            return []
    
    def get_user(self, user_id: str) -> Optional[DNGUser]:
        """Fetch a specific user by ID"""
        endpoint = f"/jts/users/{user_id}"
        
        try:
            data = self._request("GET", endpoint)
            return DNGUser(
                user_id=data.get("userId", user_id),
                name=data.get("name", ""),
                email=data.get("emailAddress"),
                roles=data.get("roles", [])
            )
        except Exception:
            return None
    
    # ==================== Project Areas ====================
    
    def get_project_areas(self) -> List[Dict[str, Any]]:
        """Fetch all project areas"""
        endpoint = "/rm/process/project-areas"
        
        try:
            data = self._request("GET", endpoint)
            return data if isinstance(data, list) else data.get("projectAreas", [])
        except Exception as e:
            logger.error(f"Failed to fetch project areas: {e}")
            return []
    
    # ==================== Requirements ====================
    
    def get_requirements(
        self,
        project_area: str,
        module_uri: Optional[str] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """
        Fetch requirements from a project area
        
        Args:
            project_area: Project area URI
            module_uri: Optional module URI to filter
            limit: Maximum number of requirements to fetch
        """
        endpoint = "/rm/views"
        
        params = {
            "projectURL": project_area,
            "size": limit
        }
        
        if module_uri:
            params["moduleUri"] = module_uri
        
        try:
            data = self._request("GET", endpoint, params=params)
            return data if isinstance(data, list) else data.get("requirements", [])
        except Exception as e:
            logger.error(f"Failed to fetch requirements: {e}")
            return []
    
    # ==================== Health Check ====================
    
    def health_check(self) -> bool:
        """Check if DNG server is accessible"""
        try:
            self._request("GET", "/jts/whoami")
            return True
        except Exception:
            return False
    
    def whoami(self) -> Dict[str, Any]:
        """Get current authenticated user info"""
        try:
            return self._request("GET", "/jts/whoami")
        except Exception:
            return {}
    
    def close(self):
        """Close the HTTP client"""
        self.client.close()
    
    def __enter__(self):
        return self
    
    def __exit__(self, *args):
        self.close()


# ==================== ETL Integration ====================

def create_dng_etl_config(
    dng_url: str,
    username: str,
    password: str,
    endpoint: str = "users"
) -> Dict[str, Any]:
    """
    Create ETL job configuration for DNG API
    
    Args:
        dng_url: DNG server URL
        username: DNG username
        password: DNG password
        endpoint: API endpoint (users, projects, requirements)
    
    Returns:
        ETL job configuration dict
    """
    credentials = f"{username}:{password}"
    encoded = base64.b64encode(credentials.encode()).decode()
    
    endpoints = {
        "users": "/jts/users",
        "projects": "/rm/process/project-areas",
        "whoami": "/jts/whoami"
    }
    
    return {
        "name": f"DNG {endpoint.title()} Import",
        "source_type": "api",
        "source_config": {
            "url": f"{dng_url.rstrip('/')}{endpoints.get(endpoint, endpoint)}",
            "method": "GET",
            "headers": {
                "Authorization": f"Basic {encoded}",
                "Accept": "application/json",
                "OSLC-Core-Version": "2.0"
            },
            "timeout": 30
        },
        "transformations": [
            {
                "type": "mapping",
                "config": {
                    "field_mapping": {
                        "userId": "user_id",
                        "name": "full_name",
                        "emailAddress": "email",
                        "uri": "dng_uri"
                    },
                    "computed_fields": {
                        "source": "field:dng",
                        "imported_at": "now"
                    }
                }
            }
        ],
        "destination_type": "database",
        "destination_config": {
            "table_name": f"dng_{endpoint}"
        }
    }
