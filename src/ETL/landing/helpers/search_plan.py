# Generate the deterministic baseline search grid and request payloads.
import math

def build_grid(center, area, spacing_meters, radius_meters):
    points = []
    earth_radius = 6_371_000
    for north in [-spacing_meters, 0, spacing_meters]:
        for east in [-spacing_meters, 0, spacing_meters]:
            points.append({
                'point_id': f'{area}_{len(points) + 1:02d}',
                'latitude': center['latitude'] + math.degrees(north / earth_radius),
                'longitude': center['longitude'] + math.degrees(
                    east / (earth_radius * math.cos(math.radians(center['latitude'])))
                ),
                'radius_meters': radius_meters
            })
    return points

def build_payload(included_types, point):
    # maxResultCount remains omitted to preserve the tested default behavior.
    return {
        'includedTypes': list(included_types),
        'rankPreference': 'DISTANCE',
        'locationRestriction': {'circle': {
            'center': {'latitude': point['latitude'], 'longitude': point['longitude']},
            'radius': point['radius_meters']
        }}
    }
