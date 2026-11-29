import requests
import time
import logging
import pandas as pd
from typing import List, Dict
from pathlib import Path
from src.config import TIMEOUT, REQUEST_DELAY
from src.config import DATA_DIR
from src.utils.auth import get_authenticated_session
from src.utils.auth import get_bare_headers
from src.utils.products import productos_unicos

logger = logging.getLogger(__name__)

PUBLIC_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:138.0) Gecko/20100101 Firefox/138.0",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.5",
    "uzlc": "true",
    "Origin": "https://www.hipermaxi.com",
    "Referer": "https://www.hipermaxi.com/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-site",
}

def get_public_session():
    """Sesión sin autenticación: solo para endpoints /public/ y clasificaciones"""
    session = requests.Session()
    session.headers.update(PUBLIC_HEADERS)
    return session, dict(PUBLIC_HEADERS)

def get_session():
    session = requests.Session()
    session.verify = False

    headers = get_bare_headers()

    return session, headers

def get_sucursales(session: requests.Session, headers: dict, base_url: str, 
                   tipo_servicio_filter: list) -> List[Dict]:
    """Obtiene todas las sucursales activas"""
    try:
        url = f"{base_url}/public/markets/activos?IdMarket=0&IdTipoServicio=0"
        response = session.get(url, headers=headers, timeout=TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        if data.get('ConError') or data.get('Estado') != 200:
            logger.error(f"Error en API sucursales: {data.get('Mensaje')}")
            return []
        
        sucursales = []
        for market in data['Dato']:
            for locatario in market.get('Locatarios', []):
                # Filtrar por tipo de servicio
                if locatario.get('IdTipoServicio') in tipo_servicio_filter:
                    sucursales.append({
                        'IdMarket': market['IdMarket'],
                        'IdRegion': market['IdRegion'],
                        'IdSucursal': locatario['IdSucursal'],
                        'Descripcion': locatario['Descripcion'],
                        'Abreviacion': locatario.get('Abreviacion', ''),
                        'IdTipoServicio': locatario.get('IdTipoServicio'),
                        'Direccion': locatario.get('Direccion', '')
                    })
        
        logger.info(f"Sucursales obtenidas: {len(sucursales)}")
        return sucursales
        
    except Exception as e:
        logger.error(f"Error obteniendo sucursales: {e}")
        return []

def get_categorias(session: requests.Session, headers: dict, base_url: str,
                   id_market: int, id_sucursal: int) -> List[Dict]:
    """Obtiene categorías para una sucursal"""
    try:
        url = f"{base_url}/markets/clasificaciones"
        params = {'IdMarket': id_market, 'IdSucursal': id_sucursal}
        response = session.get(url, params=params, headers=headers, timeout=TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        if data.get('ConError') or data.get('Estado') != 200:
            return []
        
        categorias_flat = []
        for rubro in data['Dato']:
            for categoria in rubro.get('Categorias', []):
                categorias_flat.append({
                    'IdRubro': rubro['IdRubro'],
                    'IdCategoria': categoria['IdCategoria'],
                    'DescripcionRubro': rubro['Descripcion'],
                    'DescripcionCategoria': categoria['Descripcion'],
                })
        return categorias_flat

        
    except Exception as e:
        logger.error(f"Error obteniendo categorías: {e}")
        return []
    
def get_categorias_subcategorias(session: requests.Session, headers: dict, base_url: str,
                   id_market: int, id_sucursal: int) -> List[Dict]:
    """Obtiene categorías y subcategorías para una sucursal"""
    try:
        url = f"{base_url}/markets/clasificaciones"
        params = {'IdMarket': id_market, 'IdSucursal': id_sucursal}
        response = session.get(url, params=params, headers=headers, timeout=TIMEOUT)
        response.raise_for_status()
        data = response.json()
        
        if data.get('ConError') or data.get('Estado') != 200:
            return []
        
        categorias_flat = []
        for rubro in data['Dato']:
            for categoria in rubro.get('Categorias', []):
                for subcategoria in categoria.get('SubCategorias', []):
                    categorias_flat.append({
                        'IdRubro': rubro['IdRubro'],
                        'IdCategoria': categoria['IdCategoria'],
                        'IdSubcategoria': subcategoria['IdSubcategoria'],
                        'DescripcionRubro': rubro['Descripcion'],
                        'DescripcionCategoria': categoria['Descripcion'],
                        'DescripcionSubcategoria': subcategoria['Descripcion']
                    })
        return categorias_flat
        
    except Exception as e:
        logger.error(f"Error obteniendo categorías: {e}")
        return []

def get_productos(
    session,
    headers,
    base_url,
    id_market,
    id_locatario,
    subcategoria=None,
    cantidad=100,
):
    """
    Obtiene productos de una categoría específica con paginación
    """
    productos = []
    pagina = 1

    while True:
        params = {
            "IdMarket": id_market,
            "IdLocatario": id_locatario,
            "Pagina": pagina,
            "Cantidad": cantidad,
        }

        if subcategoria is not None:
            params["IdsSubcategoria[0]"] = subcategoria

        url = f"{base_url}/public/productos"

        try:
            response = session.get(
                url,
                params=params,
                headers=headers,
                timeout=30,
            )

            response.raise_for_status()

            content_type = response.headers.get(
                "Content-Type", ""
            ).lower()

            if "application/json" not in content_type:
                raise RuntimeError(
                    f"Respuesta inesperada de Hipermaxi. "
                    f"Content-Type: {content_type}. "
                    f"URL final: {response.url.split('?')[0]}"
                )

            data = response.json()

            dato = data.get("Dato", [])

            if not dato:
                break

            productos.extend(dato)
            pagina += 1

        except Exception:
            logger.exception(
                "Error obteniendo productos de Market %s, página %s",
                id_market,
                pagina,
            )
            raise

    return productos

def scrape_hipermaxi(config: dict) -> List[Dict]:
    """Ejecuta el scraping completo de Hipermaxi"""
    logger.info("="*20)
    logger.info("INICIANDO SCRAPING: HIPERMAXI")
    
    base_url = config['base_url']
    web_url = config['web_url']
    tipo_servicio_filter = config.get('tipo_servicio_filter', [1])
    
    # Crear sesión autenticada
    session, headers = get_public_session()
    
    #sucursales = get_sucursales(session, headers, base_url, tipo_servicio_filter)
    # definimos las sucursales con las que se trabajará
    sucursales = [
                    {'IdMarket':67, 
                     'IdSucursal':67, 
                     'Descripcion': 'HIPERMAXI ROCA Y CORONADO',
                     'IdRegion': 1},
                    {'IdMarket':85, 
                     'IdSucursal':85, 
                     'Descripcion': 'HIPERMAXI SUPERCENTER',
                     'IdRegion': 1},
                    {'IdMarket':34, 
                     'IdSucursal':34, 
                     'Descripcion': 'HIPERMAXI ACHUMANI',
                     'IdRegion': 2},
                    {'IdMarket':36, 
                     'IdSucursal':36, 
                     'Descripcion': 'HIPERMAXI EL POETA',
                     'IdRegion': 2},
                    {'IdMarket':47, 
                     'IdSucursal':47, 
                     'Descripcion': 'HIPERMAXI JUAN DE LA ROSA',
                     'IdRegion': 3},
                    {'IdMarket':48, 
                     'IdSucursal':48, 
                     'Descripcion': 'HIPERMAXI SACABA',
                     'IdRegion': 3},
                  ]

    if not sucursales:
        logger.error("No se pudieron obtener sucursales")
        return []
    
    all_productos = []
    all_productos_raw = []
    
    for idx, sucursal in enumerate(sucursales, 1):
        logger.info(f"\n[{idx}/{len(sucursales)}] Procesando: {sucursal['Descripcion']} - {sucursal['IdMarket']}-{sucursal['IdSucursal']}")

        # Obtener productos
        productos = get_productos(
            session, headers, base_url,
            sucursal['IdMarket'],
            sucursal['IdSucursal'],
        )    
            
        # Agregar y eliminar variables 
        for producto in productos:
            lista_precios = {
                'IdProducto': producto.get('IdProducto'),
                'PrecioVenta': producto.get('PrecioVenta'),
                'PrecioOriginal': producto.get('PrecioOriginal'),
                'IdMarket': sucursal['IdMarket'],
                'IdRegion': sucursal['IdRegion'],
            }
            all_productos.append(lista_precios)
            
            # Guardamos productos para comparación
            lista_productos = {
                'IdProducto': producto.get('IdProducto'),
                'Descripcion': producto.get('Descripcion'),
            }
            all_productos_raw.append(lista_productos)
        
        logger.info(f"Total Productos Sucursal: {len(productos)}")
        
        time.sleep(REQUEST_DELAY)
    
    # Guardamos lista de productos únicos con id y descripción
    productos_unicos(all_productos_raw, source='hipermaxi')
    
    logger.info(f"\n{'='*20}")
    logger.info(f"RESUMEN HIPERMAXI")
    logger.info(f"Total productos: {len(all_productos)}")
    
    return all_productos
