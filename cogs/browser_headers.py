"""
Browser header randomization to bypass bot detection.
Rotates browser type, version, OS, and related sec-* headers on every call.
"""
import random


BROWSER_PROFILES = [
    {
        'browser': 'Chrome',
        'versions': [124, 125, 126, 127, 128, 129, 130, 131, 132, 133, 134, 135],
        'platforms': [
            {'os': 'Windows NT 10.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Windows NT 11.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Macintosh; Intel Mac OS X 10_15_7', 'secPlatform': '"macOS"'},
            {'os': 'X11; Linux x86_64', 'secPlatform': '"Linux"'}
        ]
    },
    {
        'browser': 'Brave',
        'versions': [132, 133, 134, 135, 136, 137, 138, 139, 140, 141, 142, 143, 144, 145],
        'platforms': [
            {'os': 'Windows NT 10.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Windows NT 11.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Macintosh; Intel Mac OS X 10_15_7', 'secPlatform': '"macOS"'}
        ]
    },
    {
        'browser': 'Edge',
        'versions': [124, 125, 126, 127, 128, 129, 130, 131, 132, 133, 134, 135],
        'platforms': [
            {'os': 'Windows NT 10.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Windows NT 11.0; Win64; x64', 'secPlatform': '"Windows"'},
            {'os': 'Macintosh; Intel Mac OS X 10_15_7', 'secPlatform': '"macOS"'}
        ]
    }
]


SEC_CH_UA = {
    'Chrome': '"Not:A-Brand";v="99", "Google Chrome";v="{version}", "Chromium";v="{version}"',
    'Brave': '"Not:A-Brand";v="99", "Brave";v="{version}", "Chromium";v="{version}"',
    'Edge': '"Not A(B)rand";v="8", "Chromium";v="{version}", "Microsoft Edge";v="{version}"',
}


def get_headers(origin: str = None) -> dict:
    """Randomized browser-like headers. `origin` (e.g. 'https://api.example.com') adds origin and referer."""
    profile = random.choice(BROWSER_PROFILES)
    version = random.choice(profile['versions'])
    platform = random.choice(profile['platforms'])
    headers = {
        'accept': 'application/json, text/plain, */*',
        # No br/zstd: aiohttp can't decode them here and would 400 on servers that send them.
        'accept-encoding': 'gzip, deflate',
        'accept-language': 'en-US,en;q=0.9',
        'content-type': 'application/x-www-form-urlencoded',
        'priority': 'u=1, i',
        'user-agent': (f"Mozilla/5.0 ({platform['os']}) AppleWebKit/537.36 (KHTML, like Gecko) "
                       f"Chrome/{version}.0.0.0 Safari/537.36"),
        'sec-ch-ua': SEC_CH_UA[profile['browser']].format(version=version),
        'sec-ch-ua-mobile': '?0',
        'sec-ch-ua-platform': platform['secPlatform'],
        'sec-fetch-dest': 'empty',
        'sec-fetch-mode': 'cors',
        'sec-fetch-site': 'same-site',
        'sec-gpc': '1',
    }
    
    if origin:
        headers['origin'] = origin
        headers['referer'] = f"{origin}/"
    
    return headers
