import asyncio
import time
import sys
from typing import List, Dict, Any, Optional
from pymodbus.client import AsyncModbusSerialClient
from pymodbus.exceptions import ModbusException

# --- 配置参数 (作为默认值或参考) ---
DEFAULT_READ_PORT = 'COM3' # 默认读取端口
SLAVE_ID = 1               # Modbus 设备 ID
TIMEOUT = 1                # 连接超时时间（秒）
# 串行通信参数
BAUDRATE = 9600
PARITY = 'N' 
STOPBITS = 1
BYTESIZE = 8
# --- 结束配置 ---

# 定义用于存储成功数据块的类型
SuccessfulChunk = Dict[str, Any]

# --- 同步阻塞函数：用于获取用户输入 (保持不变) ---

def get_integer_input(prompt: str, min_val: int = 1, default_val: int = 100) -> int:
    """获取并校验整数输入"""
    while True:
        try:
            val_str = input(f"{prompt} (默认: {default_val}): ").strip()
            if not val_str:
                return default_val
            val = int(val_str)
            if val < min_val:
                raise ValueError(f"数值必须大于或等于 {min_val}")
            return val
        except ValueError as e:
            print(f"输入错误: 请输入有效的整数。{e}")

def prompt_for_read_config() -> Dict[str, Any]:
    """提示用户输入读取的配置参数"""
    print("\n" + "="*60)
    print("--- 阶段零：配置读取参数 ---")
    print("="*60)
    
    read_port = input(f"请输入【读取】操作的 COM 端口名 (默认: {DEFAULT_READ_PORT}): ").strip() or DEFAULT_READ_PORT
    start_address = get_integer_input("请输入读取的【起始地址】(0-based)", min_val=0, default_val=0)
    count = get_integer_input("请输入读取的【寄存器总数量】", min_val=1, default_val=10000)
    chunk_size = get_integer_input("请输入【单帧最大读取数量】(分块大小, 建议 100-125)", min_val=1, default_val=100)
    if chunk_size > 125:
        print("⚠️ 警告: 最佳实践建议块大小不超过 125。")
        
    return {
        "read_port": read_port,
        "start_address": start_address,
        "count": count,
        "chunk_size": chunk_size
    }

def prompt_for_write_config(read_port_used: str, max_count: int) -> Dict[str, Any]:
    """提示用户输入写入的配置参数"""
    print("\n" + "="*60)
    print("--- 阶段二：配置写入参数 ---")
    print("="*60)
    
    write_port = input(f"请输入用于【写入】操作的 COM 端口名 (当前读取端口: {read_port_used}): ").strip()
    write_start_address = get_integer_input("请输入写入的【起始地址】(0-based)", min_val=0, default_val=0)

    while True:
        # 注意：这里读取的是用户想写入的数量，而不是实际读取到的数量
        write_count = get_integer_input(f"请输入写入的【寄存器总数量】(最大 {max_count})", min_val=1, default_val=max_count)
        if write_count <= max_count:
            break
        print(f"输入错误: 写入数量不能超过已读取的最大数量 {max_count}。")

    write_chunk_size = get_integer_input("请输入【单帧最大写入数量】(分块大小, 建议 100-125)", min_val=1, default_val=100)
    
    input("\n按 Enter 键开始执行写入操作...")
    
    return {
        "write_port": write_port,
        "start_address": write_start_address,
        "count": write_count,
        "chunk_size": write_chunk_size # 虽然写入函数会忽略，但保留以记录用户意图
    }

# --- Modbus 异步操作函数 ---

async def read_holding_registers_chunked(client, slave_id, start_address, total_count, chunk_size) -> List[SuccessfulChunk]:
    """分块读取保持寄存器，失败时继续，并返回成功读取的数据块列表。"""
    
    successful_chunks: List[SuccessfulChunk] = []
    num_chunks = (total_count + chunk_size - 1) // chunk_size
    
    print(f"📖 正在分块读取 {total_count} 个寄存器 (共 {num_chunks} 块)...")
    
    total_successfully_read = 0

    for i in range(num_chunks):
        current_address = start_address + i * chunk_size
        current_count = min(chunk_size, total_count - (i * chunk_size))

        try:
            # 记录尝试读取的地址范围
            print(f"   -> 尝试读取: 地址 {current_address} (共 {current_count} 个)...", end="", flush=True)
            
            response = await client.read_holding_registers(
                current_address,        
                count=current_count,    
                device_id=slave_id      
            )

            if response.isError():
                # 遇到 Modbus 协议级别的错误，跳过并继续
                print(f"❌ 失败，从机报告异常: {response}")
                continue 
            
            if hasattr(response, 'registers') and response.registers is not None:
                if len(response.registers) == current_count:
                    # 成功读取，将地址和值存储为一块
                    successful_chunks.append({
                        "address": current_address, 
                        "values": response.registers
                    })
                    total_successfully_read += len(response.registers)
                    print(f"✅ 成功，共 {total_successfully_read} 个值。")
                else:
                    # 读取数量不匹配，视为失败
                    print(f"❌ 失败，返回数量 {len(response.registers)} 不匹配请求数量 {current_count}")
                    
                await asyncio.sleep(0.01)
            else:
                print(f"⚠️ 警告，返回的寄存器列表为空。")
                
        except Exception as e:
            # 遇到连接/IO/其他异常，跳过并继续
            print(f"❌ 失败，连接或IO异常: {e}")
            continue

    return successful_chunks

async def write_successful_chunks(client, slave_id, successful_chunks: List[SuccessfulChunk]):
    """遍历成功读取的数据块列表，逐块写入。"""
    
    if not successful_chunks:
        print("⚠️ 没有成功读取的数据块，跳过写入操作。")
        return True
        
    total_chunks = len(successful_chunks)
    print(f"📝 正在写入 {total_chunks} 个成功读取的数据块...")
    
    write_success = True
    for i, chunk in enumerate(successful_chunks):
        current_address = chunk['address']
        current_values = chunk['values']
        
        try:
            print(f"   -> 尝试写入: 地址 {current_address} (共 {len(current_values)} 个)...", end="", flush=True)

            response = await client.write_registers(
                current_address,        
                current_values,         
                device_id=slave_id      
            )

            if response.isError():
                print(f"❌ 失败，从机报告异常: {response}. 停止写入后续数据。")
                write_success = False
                break
            
            print("✅ 成功。")
            await asyncio.sleep(0.01) 
            
        except Exception as e:
            print(f"❌ 失败，写入过程中发生异常: {e}. 停止写入后续数据。")
            write_success = False
            break

    return write_success


# --- 主异步函数 ---
async def main():
    
    # 阶段零：获取读取配置
    read_config = await asyncio.to_thread(prompt_for_read_config)
    
    read_port = read_config['read_port']
    read_start_address = read_config['start_address']
    read_count_expected = read_config['count']
    read_chunk_size = read_config['chunk_size']
    
    print(f"\n🚀 正在初始化读取客户端...")
    
    # 1. 客户端实例 1: 用于读取 (READ_CLIENT)
    read_client = AsyncModbusSerialClient(
        port=read_port, baudrate=BAUDRATE, parity=PARITY, 
        stopbits=STOPBITS, bytesize=BYTESIZE, timeout=TIMEOUT
    )

    # --- 第一阶段：读取数据 ---
    print("\n" + "="*50)
    print(f"--- 第一阶段：开始从 {read_port} 读取数据 ---")
    print("="*50)
    
    try:
        await read_client.connect()
    except Exception as e:
        print(f"❌ 无法连接到读取端口 {read_port}。连接异常: {e}")
        return
    
    if not read_client.connected:
        print(f"❌ 无法连接到读取端口 {read_port}，程序终止。")
        return

    start_time = time.time()
    
    # 容错读取
    successful_chunks = await read_holding_registers_chunked(
        read_client, SLAVE_ID, read_start_address, read_count_expected, read_chunk_size
    )
    read_time = time.time()
    
    # 必须在读取完成后立即关闭读取客户端
    read_client.close() 

    if not successful_chunks:
        print(f"\n❌ 读取失败！在 {read_count_expected} 个预期寄存器中，未成功读取到任何数据块。程序终止。")
        return
    
    total_read_registers = sum(len(c['values']) for c in successful_chunks)
    
    print(f"\n✨ 读取完成！在 {read_count_expected} 个预期寄存器中，成功读取到 {total_read_registers} 个寄存器值 ({len(successful_chunks)} 个数据块)。")
    print(f"⏱️ 读取耗时: {read_time - start_time:.2f} 秒。")

    # --- 第二阶段：用户暂停并输入新的写入配置 ---
    write_config = await asyncio.to_thread(prompt_for_write_config, read_port, total_read_registers)

    write_port = write_config['write_port']
    
    if not write_port:
        print("\n⚠️ 未指定写入端口，程序终止。")
        return

    # 2. 客户端实例 2: 用于写入 (WRITE_CLIENT)
    write_client = AsyncModbusSerialClient(
        port=write_port, baudrate=BAUDRATE, parity=PARITY, 
        stopbits=STOPBITS, bytesize=BYTESIZE, timeout=TIMEOUT
    )

    # --- 第三阶段：连接写入端口并写入数据 ---
    print("\n" + "="*50)
    print(f"--- 第三阶段：连接到 {write_port} 并开始写入数据 ---")
    print("="*50)
    
    try:
        await write_client.connect()
    except Exception as e:
        print(f"❌ 无法连接到写入端口 {write_port}。连接异常: {e}")
        return

    if not write_client.connected:
        print(f"❌ 无法连接到写入端口 {write_port}，程序终止。")
        return

    # 写入数据（直接使用成功读取的块）
    write_success = await write_successful_chunks(
        write_client, SLAVE_ID, successful_chunks
    )
    end_time = time.time()

    if write_success:
        print(f"\n🎉 写入成功！{total_read_registers} 个寄存器值已从 {read_port} 复制到 {write_port}。")
        print(f"⏱️ 总操作耗时: {end_time - start_time:.2f} 秒。")
    else:
        print("\n❌ 写入操作失败或提前终止。")

    # 4. 关闭写入客户端
    write_client.close()
    print("🔌 写入连接已关闭。")

# --- 运行主函数 ---
if __name__ == "__main__":
    if sys.platform == "win32":
        try:
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        except AttributeError:
             pass
        
    asyncio.run(main())
