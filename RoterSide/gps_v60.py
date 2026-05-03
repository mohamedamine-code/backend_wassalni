# coding=utf-8
import ops
import re

SERVER_HOST = "janae-categorical-adaptively.ngrok-free.dev"
ROUTER_SECRET = "router-transtu-secret"

def ops_condition(ops):
    status, err = ops.timer.relative("t1", 20)
    return status

def ops_execute(ops):
    try:
        handle0, err0 = ops.cli.open()
        ops.cli.execute(handle0, "ping 8.8.8.8")
        ops.cli.close(handle0)

        handle, err = ops.cli.open()
        result, n1, n2 = ops.cli.execute(handle, "display gps 0")
        ops.cli.close(handle)

        lon = re.search(r"longitude is ([\d.\-]+)", str(result))
        lat = re.search(r"latitude is ([\d.\-]+)", str(result))
        spd = re.search(r"speed is ([\d.\-]+)", str(result))
        alt = re.search(r"altitude is ([\d.\-]+)", str(result))

        if lat and lon:
            lat_v = lat.group(1)
            lon_v = lon.group(1)
            spd_v = spd.group(1) if spd else "0.0"
            alt_v = alt.group(1) if alt else "0.0"
            vehicle_id = "M5"

            url = ("http://" + SERVER_HOST + "/api/gps/" + ROUTER_SECRET +"/" + lat_v + "/" + lon_v + "/" + spd_v + "/" + alt_v + "/" + vehicle_id)

            handle2, err2 = ops.cli.open()
            ops.cli.execute(handle2, "system-view")
            ops.cli.execute(handle2, "http get -c 1 url " + url)
            ops.cli.close(handle2)
    except Exception:
        pass
    return 0