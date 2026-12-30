from gustavo_sdk.infrastructure.integration.ibge_client import IBGEClient

def main():
    client = IBGEClient(timeout=30)

    endpoints = [
        "regioes",
        "estados",
        "municipios",
        "mesorregioes",
        "microrregioes",
        "regioes-imediatas",
        "regioes-intermediarias",
    ]

    try:
        for endpoint in endpoints:
            print(f"\nTestando endpoint: {endpoint}")

            dados = client.get(endpoint)

            print(f"Quantidade: {len(dados)}")
            print(f"Tipo: {type(dados)}")
            print(f"Primeiro registro: {dados[0] if dados else 'Lista vazia'}")

    except Exception as error:
        print(f"Erro durante o teste: {type(error).__name__}: {error}")
        raise

    finally:
        client.close()


if __name__ == "__main__":
    main()
